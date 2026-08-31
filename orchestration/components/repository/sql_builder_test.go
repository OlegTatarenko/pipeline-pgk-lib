package repository

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/postgres"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utilsuow "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/uow"
)

func TestSQLBuilders(t *testing.T) {
	s := &sqlBuildExecuter{
		Table:   "jobs",
		Inserts: []string{"id", "status"},
		Sets:    []string{"status"},
		Selects: []string{"id", "status"},
		Where:   map[string]any{"id": struct{}{}},
		Join:    []string{"orders ON orders.id = jobs.id"},
		GroupBy: []string{"jobs.id"},
		Suffix:  "ON CONFLICT DO NOTHING",
	}
	query, args, err := (&sqlSaveBuilder{sqlBuildExecuter: s}).buildInsert(map[string]any{"id": 1, "status": "new", "ignored": true})
	if err != nil || !strings.Contains(query, "INSERT INTO jobs") || !strings.Contains(query, "ON CONFLICT") ||
		!reflect.DeepEqual(args, []any{1, "new"}) {
		t.Fatalf("insert query=%q args=%#v err=%v", query, args, err)
	}
	query, args, err = s.buildSet(map[string]any{"id": 1, "status": "done"})
	if err != nil || !strings.Contains(query, "UPDATE jobs SET status = $1 WHERE id = $2") ||
		!reflect.DeepEqual(args, []any{"done", 1}) {
		t.Fatalf("set query=%q args=%#v err=%v", query, args, err)
	}
	query, args, err = s.buildSelect(map[string]any{"id": 1, "ignored": true})
	if err != nil || !strings.Contains(query, "SELECT id, status FROM jobs") ||
		!strings.Contains(query, "INNER JOIN") || !strings.Contains(query, "GROUP BY jobs.id") ||
		!reflect.DeepEqual(args, []any{1}) {
		t.Fatalf("select query=%q args=%#v err=%v", query, args, err)
	}
}

func TestNewSQLBuildExecuterValidationAndConfig(t *testing.T) {
	RegisterSuffixes(map[string]string{
		"test_do_nothing_suffix": "ON CONFLICT DO NOTHING",
	})
	if _, err := newSQLBuildExecuter(context.Background(), "x", nil, map[string]any{}); err == nil {
		t.Fatal("missing table accepted")
	}
	table := "jobs"
	s, err := newSQLBuildExecuter(context.Background(), "x", nil, map[string]any{
		"table_name":    &table,
		"insert_fields": []string{"id"},
		"where":         []string{"id"},
		"join":          []string{"orders ON true"},
		"group_by":      []string{"id"},
		"suffix":        stringPointer("test_do_nothing_suffix"),
		"unknown":       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if s.Table != "jobs" || !reflect.DeepEqual(s.Inserts, []string{"id"}) || len(s.Where) != 1 || s.Suffix == "" {
		t.Fatalf("builder=%#v", s)
	}
	if _, err := convertCfgArray("bad"); err == nil {
		t.Fatal("invalid config array accepted")
	}
	badTable := map[string]any{"table_name": &table, "insert_fields": "bad"}
	if _, err := newSQLBuildExecuter(context.Background(), "x", nil, badTable); err == nil {
		t.Fatal("invalid insert fields accepted")
	}
}

func TestApplyPassthrough(t *testing.T) {
	r := &Repository{passthroughFields: []string{"request_id", "existing"}}
	output := []map[string]any{{"existing": "output"}}
	r.applyPassthrough(map[string]any{"request_id": "r1", "existing": "input"}, output)
	if !reflect.DeepEqual(output[0], map[string]any{"request_id": "r1", "existing": "output"}) {
		t.Fatalf("output=%#v", output)
	}
	r.passthroughFields = nil
	r.applyPassthrough(map[string]any{"x": 1}, output)
}

func stringPointer(value string) *string { return &value }

type unitOfWorkStub struct {
	ports.UnitOfWork
	execErr   error
	queryErr  error
	queryRows pgx.Rows
	queries   []string
	queryArgs [][]any
}

func (u *unitOfWorkStub) Exec(_ context.Context, query string, _ ...any) (pgconn.CommandTag, error) {
	u.queries = append(u.queries, query)
	return pgconn.NewCommandTag("UPDATE 1"), u.execErr
}

func (u *unitOfWorkStub) Query(_ context.Context, query string, args ...any) (pgx.Rows, error) {
	u.queries = append(u.queries, query)
	u.queryArgs = append(u.queryArgs, args)
	return u.queryRows, u.queryErr
}

type rowsStub struct {
	columns []pgconn.FieldDescription
	rows    [][]any
	index   int
	scanErr error
	closed  bool
}

func newRowsStub(columns []string, rows ...[]any) *rowsStub {
	descriptions := make([]pgconn.FieldDescription, len(columns))
	for i, column := range columns {
		descriptions[i].Name = column
	}
	return &rowsStub{columns: descriptions, rows: rows, index: -1}
}

func (r *rowsStub) Close()                                       { r.closed = true }
func (*rowsStub) Err() error                                     { return nil }
func (*rowsStub) CommandTag() pgconn.CommandTag                  { return pgconn.CommandTag{} }
func (r *rowsStub) FieldDescriptions() []pgconn.FieldDescription { return r.columns }
func (r *rowsStub) Next() bool {
	r.index++
	if r.index >= len(r.rows) {
		r.Close()
		return false
	}
	return true
}
func (r *rowsStub) Scan(destinations ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	for i, value := range r.rows[r.index] {
		*destinations[i].(*any) = value
	}
	return nil
}
func (r *rowsStub) Values() ([]any, error) { return r.rows[r.index], nil }
func (*rowsStub) RawValues() [][]byte      { return nil }
func (*rowsStub) Conn() *pgx.Conn          { return nil }

func TestRepositoryExecutorOnlyRun(t *testing.T) {
	ctx := postgres.WithPGInContext(context.Background(), (*pgxpool.Pool)(nil))
	proc, err := NewRepository(ctx, options.RepositoryConfig{
		Name: "logic", ExecutorOnly: true,
		RepositoryFns: map[string]options.RepositoryFunc{
			"map": func(_ context.Context, rows []map[string]any) ([]map[string]any, error) {
				rows[0]["mapped"] = true
				return rows, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := proc.(*Repository)
	if r.GetExecutor() == nil {
		// A typed nil pgx pool is still the configured executor interface.
		t.Fatal("executor missing")
	}
	if _, err := r.Run(context.Background(), []map[string]any{{}}); err == nil {
		t.Fatal("missing uow accepted")
	}
	runCtx := utilsuow.WithUOW(context.Background(), &unitOfWorkStub{})
	got, err := r.Run(runCtx, []map[string]any{{"id": 1}})
	if err != nil || got.([]map[string]any)[0]["mapped"] != true {
		t.Fatalf("got=%#v err=%v", got, err)
	}
	if _, err := r.Run(runCtx, "bad"); err == nil {
		t.Fatal("invalid input accepted")
	}
}

func TestRepositorySaveAndSetRun(t *testing.T) {
	ctx := postgres.WithPGInContext(context.Background(), (*pgxpool.Pool)(nil))
	table := "jobs"
	for _, tc := range []struct {
		name string
		cfg  options.RepositoryConfig
	}{
		{name: "save", cfg: options.RepositoryConfig{Name: "save_jobs", InsertFields: []string{"id"}, TableName: &table}},
		{name: "set", cfg: options.RepositoryConfig{Name: "set_jobs", SetFields: []string{"status"}, WhereFields: []string{"id"}, TableName: &table}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, err := NewRepository(ctx, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			tx := &unitOfWorkStub{}
			runCtx := utilsuow.WithUOW(context.Background(), tx)
			got, err := proc.Run(runCtx, []map[string]any{{"id": 1, "status": "done"}})
			if err != nil || len(got.([]map[string]any)) != 1 || len(tx.queries) != 1 {
				t.Fatalf("got=%#v queries=%#v err=%v", got, tx.queries, err)
			}
		})
	}
}

func TestRepositoryGetRunAndMapping(t *testing.T) {
	ctx := postgres.WithPGInContext(context.Background(), (*pgxpool.Pool)(nil))
	table := "jobs"
	proc, err := NewRepository(ctx, options.RepositoryConfig{
		Name:              "get_jobs",
		Type:              "get",
		SelectFields:      []string{"id", "status"},
		WhereFields:       []string{"id"},
		TableName:         &table,
		PassthroughFields: []string{"request_id"},
	})
	if err != nil {
		t.Fatal(err)
	}

	rows := newRowsStub([]string{"id", "status"}, []any{int64(7), []byte("ready")})
	tx := &unitOfWorkStub{queryRows: rows}
	runCtx := utilsuow.WithUOW(context.Background(), tx)
	got, err := proc.Run(runCtx, []map[string]any{{"id": 7, "request_id": "req-1"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []map[string]any{{"id": int64(7), "status": "ready", "request_id": "req-1"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%#v want=%#v", got, want)
	}
	if len(tx.queries) != 1 || !strings.Contains(tx.queries[0], "SELECT id, status FROM jobs WHERE id = $1") ||
		!reflect.DeepEqual(tx.queryArgs, [][]any{{7}}) || !rows.closed {
		t.Fatalf("queries=%#v args=%#v rows_closed=%v", tx.queries, tx.queryArgs, rows.closed)
	}

	t.Run("query error", func(t *testing.T) {
		tx := &unitOfWorkStub{queryErr: errors.New("query failed")}
		_, err := proc.Run(utilsuow.WithUOW(context.Background(), tx), []map[string]any{{"id": 7}})
		if err == nil || !strings.Contains(err.Error(), "query failed") {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("no rows", func(t *testing.T) {
		tx := &unitOfWorkStub{queryRows: newRowsStub([]string{"id", "status"})}
		_, err := proc.Run(utilsuow.WithUOW(context.Background(), tx), []map[string]any{{"id": 7}})
		var logicErr *ports.LogicError
		if !errors.As(err, &logicErr) {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("scan error", func(t *testing.T) {
		rows := newRowsStub([]string{"id"}, []any{int64(7)})
		rows.scanErr = errors.New("scan failed")
		tx := &unitOfWorkStub{queryRows: rows}
		_, err := proc.Run(utilsuow.WithUOW(context.Background(), tx), []map[string]any{{"id": 7}})
		if err == nil || !strings.Contains(err.Error(), "scan failed") || !rows.closed {
			t.Fatalf("err=%v rows_closed=%v", err, rows.closed)
		}
	})
}

func TestRepositoryConstructionAndFunctionFailures(t *testing.T) {
	ctx := postgres.WithPGInContext(context.Background(), (*pgxpool.Pool)(nil))
	table := "jobs"
	cases := []options.RepositoryConfig{
		{Name: "logic", ExecutorOnly: true},
		{Name: "save_jobs"},
		{Name: "save_jobs", InsertFields: []string{"id"}},
		{Name: "unsupported", InsertFields: []string{"id"}, TableName: &table},
	}
	for _, cfg := range cases {
		if _, err := NewRepository(ctx, cfg); err == nil {
			t.Fatalf("cfg=%#v accepted", cfg)
		}
	}
	if _, err := NewRepository(context.Background(), options.RepositoryConfig{}); err == nil {
		t.Fatal("missing executor accepted")
	}

	proc, err := NewRepository(ctx, options.RepositoryConfig{
		Name: "logic", ExecutorOnly: true,
		RepositoryFns: map[string]options.RepositoryFunc{
			"fail": func(context.Context, []map[string]any) ([]map[string]any, error) {
				return nil, errors.New("mapping failed")
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx := utilsuow.WithUOW(context.Background(), &unitOfWorkStub{})
	if _, err := proc.Run(runCtx, []map[string]any{{}}); err == nil || !strings.Contains(err.Error(), "mapping failed") {
		t.Fatalf("err=%v", err)
	}
}
