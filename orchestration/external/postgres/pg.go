package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

type pgPoolKey string

const (
	pgPoolKeyValue pgPoolKey = "postgres"
)

// ExtractPgError достает ошибку из PgError
func ExtractPgError(err error) error {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return err
	}
	if pgErr.Detail != "" {
		err = errors.New(pgErr.Detail)
		return err
	}
	err = errors.New(pgErr.Message)
	return err
}

// PgxPollConfig создает конфиг для pgxpoll
func PgxPollConfig(host, dbname, user, passwd string, port int, maxConn int32, sslEnabled, binaryParameters bool) (
	config *pgxpool.Config,
	err error,
) {
	pgSSLMode := "disable"
	if sslEnabled {
		pgSSLMode = "require"
	}
	config, err = pgxpool.ParseConfig(
		fmt.Sprintf("user=%s password=%s host=%s port=%d dbname=%s sslmode=%s pool_max_conns=%d",
			user, passwd, host, port, dbname, pgSSLMode, maxConn,
		),
	)
	if err != nil {
		return
	}

	// Держим пул «свежим», чтобы после сетевых сбоев мёртвые соединения быстрее
	// вычищались health-check'ом пула, а тёплое соединение помогало быстрому
	// восстановлению. Форс-сброс залипшего пула делает health.RunDBPoolSupervisor.
	config.HealthCheckPeriod = 15 * time.Second
	config.MaxConnLifetime = 30 * time.Minute
	config.MaxConnIdleTime = 5 * time.Minute
	config.MinConns = 1

	return
}

// WithPGInContext соединение с БД сохраняем в контексте
func WithPGInContext(ctx context.Context, pg *pgxpool.Pool) context.Context {
	return context.WithValue(ctx, pgPoolKeyValue, pg)
}

// PGFromContext достаем пул из контекста
func PGFromContext(ctx context.Context) (*pgxpool.Pool, error) {
	pool, ok := ctx.Value(pgPoolKeyValue).(*pgxpool.Pool)
	if !ok {
		return nil, errors.New("no pool connection found for the process")
	}
	return pool, nil
}

// RunDBMigrations накатывает миграции goose из каталога migrationPath.
// Если migrationPath пустой, используется ./migration относительно рабочей директории.
func RunDBMigrations(ctx context.Context, pgConnPool *pgxpool.Pool, migrationPath string) error {
	if migrationPath == "" {
		wd, _ := os.Getwd()
		migrationPath = filepath.Join(wd, "migration")
	}
	if _, err := os.Stat(migrationPath); os.IsNotExist(err) {
		return fmt.Errorf("migrations directory not found at %s", migrationPath)
	}
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[db_migrations] loading migrations from directory %s", migrationPath))
	files, err := os.ReadDir(migrationPath)
	if err != nil {
		return fmt.Errorf("[db_migrations] failed to read migrations directory:%w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("[db_migrations] no migrations found at %s", migrationPath)
	}
	fileNames := make([]string, 0, len(files))
	for _, file := range files {
		fileNames = append(fileNames, file.Name()+",")
	}
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[db_migrations] following files found: %s", fileNames))
	if err = goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("failed to set goose dialect: %w", err)
	}
	db := stdlib.OpenDBFromPool(pgConnPool)
	defer func() {
		_ = db.Close()
	}()
	if err := goose.Up(db, migrationPath); err != nil {
		return fmt.Errorf("failed to run migrations: %w", err)
	}
	return nil
}
