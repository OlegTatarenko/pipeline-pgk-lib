package flow

import (
	"context"
	"errors"
	"fmt"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

// FlowBuilder отвечает за построение дерева процессов
type FlowBuilder struct {
	processBuilder *ProcessBuilder
	onChildError   func(parentName, childName string)
}

// ProcessNode ...
type ProcessNode struct {
	name     string
	typeName string
	step     ports.Process
	children []*ProcessNode
}

// NewFlowBuilder ...
func NewFlowBuilder(processBuilder *ProcessBuilder) *FlowBuilder {
	return &FlowBuilder{
		processBuilder: processBuilder,
	}
}

// WithOnChildError задаёт хук ошибок дочерних узлов для всех director'ов этого builder.
func (b *FlowBuilder) WithOnChildError(fn func(parentName, childName string)) *FlowBuilder {
	b.onChildError = fn
	return b
}

// BuildProcessTree строит дерево процессов из конфигурации
func (b *FlowBuilder) BuildProcessTree(ctx context.Context, config map[string]interface{}) (*ProcessNode, error) {
	return b.buildNode(ctx, config)
}

// buildNode рекурсивно строит узел дерева процессов
func (b *FlowBuilder) buildNode(ctx context.Context, config map[string]interface{}) (*ProcessNode, error) {
	prType := config["type"].(string)
	if prType == "" {
		return nil, errors.New("missing type in process options")
	}
	// Инициализируем шаг
	pr, err := b.processBuilder.CreateProcess(ctx, prType, config)
	if err != nil {
		return nil, err
	}
	processNodeName, _ := config["name"].(string)
	node := &ProcessNode{step: pr, typeName: prType, name: processNodeName}
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[flow builder] builded process node %s", processNodeName))
	if childRaw, ok := config["next_process"].(map[string]interface{}); ok && childRaw != nil {
		for _, child := range childRaw {
			var childNode *ProcessNode
			childProcess := child.(*Process)
			childNode, err = b.buildNode(ctx, childProcess.Config)
			if err != nil {
				utillogging.ErrorMessage(ctx, fmt.Sprintf("[handler:init] child build failed due to error: %v", err))
				return nil, err
			}
			node.children = append(node.children, childNode)
		}
	}
	return node, nil
}

// ValidateProcessTree проверяет корректность построенного дерева
func (b *FlowBuilder) ValidateProcessTree(node *ProcessNode) error {
	if node == nil {
		return errors.New("process tree is nil")
	}
	if node.step == nil {
		return fmt.Errorf("process step is nil for type %s", node.typeName)
	}
	// Рекурсивно проверяем дочерние узлы
	for i, child := range node.children {
		if err := b.ValidateProcessTree(child); err != nil {
			return fmt.Errorf("validation failed for child %d: %w", i, err)
		}
	}
	return nil
}
