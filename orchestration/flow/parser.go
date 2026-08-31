package flow

import (
	"context"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

type ProcessList struct {
	Processes []Process `yaml:"processes"`
}

const (
	registryFileSuffix = "registry.yml"
	pipelineFolderName = "pipelines" // Директива go:embed определяет название папки при контейнерой сборке
)

type typeList struct {
	Types map[string]map[string]interface{} `yaml:"types"`
}

var list typeList

// LoadFlow ...
func LoadFlow(ctx context.Context, pipelinesRoute string, dirs []string, envConfigMap map[string]map[string]interface{}) (config []Config, err error) {
	for _, dir := range dirs {
		var data []byte
		workingDir, _ := os.Getwd()
		dirFullPath := fmt.Sprintf("%s/%s/%s/%s", workingDir, pipelinesRoute, pipelineFolderName, dir)
		files, dE := os.ReadDir(dirFullPath)
		if dE != nil {
			err = fmt.Errorf("failed to open config directory:%s:error:%s", dir, dE.Error())
			return
		}
		var dirConfig = Config{
			Name:      dir,
			Processes: make(map[string]Process, 0),
		}
		for _, f := range files {
			// Cобираем все конфиги процессов по файлам - учитываем только расширение .yml
			if !strings.HasSuffix(f.Name(), ".yml") {
				continue
			}
			fullPath := fmt.Sprintf("%s/%s", dirFullPath, f.Name())
			// Если файл с регистром конфигами процессов, то распаршиваем его в структуру конфига
			if strings.Contains(f.Name(), registryFileSuffix) {
				err = parseRegistryFile(ctx, fullPath)
				if err != nil {
					err = fmt.Errorf("failed to parse registry directory:%s:file:%s:error:%s",
						dir, f.Name(), err.Error())
				}
				continue
			}
			data, err = os.ReadFile(fullPath)
			if err != nil {
				err = fmt.Errorf("failed to read bytes:file:%s:directory:%s:error:%s",
					f.Name(), dir, err.Error())
				return
			}
			var fileConfig Config
			err = yaml.Unmarshal(data, &fileConfig)
			if err != nil {
				err = fmt.Errorf("failed to unmarshal config into struct:file:%s:directory:%s:error:%s",
					f.Name(), dir, err.Error())
				return
			}
			for name, process := range fileConfig.Processes {
				process.Name = name
				if _, exist := dirConfig.Processes[process.Name]; !exist {
					dirConfig.Processes[process.Name] = process
				} else {
					for nPn, nPData := range process.NextProcess {
						nextProcessMap, ok := nPData.(map[string]interface{})
						if !ok {
							err = fmt.Errorf("next process data isn't valid:process:%s:next process name:%s",
								process.Name, nPn)
							return
						}
						var parsedNextProcess map[string]interface{}
						parsedNextProcess, ok = nextProcessMap["next_process"].(map[string]interface{})
						if !ok {
							parsedNextProcess = nil
						}
						nextProcessToAdd := Process{
							Name:        nPn,
							Type:        nextProcessMap["type"].(string),
							NextProcess: parsedNextProcess,
						}
						parentProcess := dirConfig.Processes[process.Name]
						err = parentProcess.addNextProcess(nextProcessToAdd)
						if err != nil {
							return
						}
						dirConfig.Processes[process.Name] = parentProcess
					}
				}
			}
		}
		// Cобираем значения конфигов из регистра в директории
		for prN, prPayload := range dirConfig.Processes {
			prPayload.Name = prN
			// Закидываем мапу с переменные окружения при загрузке конфига
			err = uploadConfig(&prPayload, envConfigMap[dirConfig.Name])
			if err != nil {
				return
			}
			dirConfig.Processes[prN] = prPayload
		}
		// Компануем конфиги из разных папок(разные вендоры) в один слайс
		config = append(config, dirConfig)
	}
	return config, err
}

func uploadConfig(p *Process, envConfigMap map[string]interface{}) (err error) {
	p.Config, err = p.getConfig(envConfigMap)
	if err != nil {
		return
	}
	for prName, prPayload := range p.NextProcess {
		var (
			prToProceed    = new(Process)
			prToProceedMap map[string]interface{}
		)
		if _, ok := prPayload.(map[string]interface{}); ok {
			prToProceedMap, _ = prPayload.(map[string]interface{})
			prToProceed.Name = prName
			prToProceed.Type, _ = prToProceedMap["type"].(string)
			prToProceed.NextProcess, _ = prToProceedMap["next_process"].(map[string]any)
		} else {
			if _, ok = prPayload.(Process); !ok {
				return fmt.Errorf("invalid payload format:%s", prPayload)
			}
			*prToProceed = prPayload.(Process)
		}

		err = uploadConfig(prToProceed, envConfigMap)
		if err != nil {
			return
		}
		// Закидываем конфиги, которые у нас обозначены во флоу
		for key, value := range prToProceedMap {
			if key != "type" && key != "next_process" {
				prToProceed.Config[key] = value
			}
		}
		p.NextProcess[prName] = prToProceed
	}
	return
}

func (p *Process) getConfig(envConfigMap map[string]interface{}) (cfg map[string]interface{}, err error) {
	var (
		ok          bool
		cfgMap      map[string]interface{}
		registryMap map[string]interface{}
		vString     string
	)
	registryMap, ok = list.Types[p.Type]
	if !ok {
		err = fmt.Errorf("wrong format of config in types:%v", p)
		return
	}
	var cfgInterface interface{}
	cfgInterface, ok = registryMap[p.Name].(map[string]interface{})
	if !ok {
		cfgInterface = make(map[string]interface{})
	} // конфигурация может быть и пустой(как у валидаторов)
	cfg, ok = cfgInterface.(map[string]interface{})
	if !ok {
		err = fmt.Errorf("wrong format of config:%s:%s", p.Name, p.Type)
		return
	}
	// Делаем копию мапы конфига из регистра т.к. будем в нее добавлять еще данные
	// и она должна быть в оригинальном состоянии
	cfgMap = make(map[string]interface{}, len(cfg)+3)
	for k, v := range cfg {
		vString, ok = v.(string)
		if ok {
			if envValue, exist := envConfigMap[vString]; exist {
				cfgMap[k] = envValue
				continue
			}
		}
		cfgMap[k] = v
	}
	cfgMap["name"] = p.Name
	cfgMap["type"] = p.Type
	cfgMap["next_process"] = p.NextProcess
	return cfgMap, err
}

func (p *Process) addNextProcess(pToAdd Process) (err error) {
	if p.NextProcess == nil {
		p.NextProcess = make(map[string]interface{})
	}
	if _, exist := p.NextProcess[pToAdd.Name]; !exist {
		p.NextProcess[pToAdd.Name] = pToAdd
		return
	}

	var newParentProcess Process
	var ok bool
	processData, ok := p.NextProcess[pToAdd.Name].(map[string]interface{})
	if ok {
		newParentProcess = Process{
			Name: pToAdd.Name,
		}
		newParentProcess.Type, ok = processData["type"].(string)
		if !ok {
			err = fmt.Errorf("type is missing:parent process:%s:next process name:%s",
				p.Name, pToAdd.Name)
			return
		}
		newParentProcess.NextProcess, ok = processData["next_process"].(map[string]interface{})
		if !ok {
			newParentProcess.NextProcess = nil
		}
	} else {
		newParentProcess, ok = p.NextProcess[pToAdd.Name].(Process)
		if !ok {
			err = fmt.Errorf("invalid next process cfg: parent process:%s:next process name:%s",
				p.Name, pToAdd.Name)
			return
		}
	}

	p.NextProcess[pToAdd.Name] = newParentProcess
	for childProcessName, childProcessData := range pToAdd.NextProcess {
		var (
			childProcess    Process
			childProcessMap map[string]interface{}
		)
		childProcess.Name = childProcessName
		childProcessMap, ok = childProcessData.(map[string]interface{})
		if !ok {
			err = fmt.Errorf("invalid child process cfg:%s",
				childProcessName)
			return
		}
		childProcess.Type, ok = childProcessMap["type"].(string)
		if !ok {
			err = fmt.Errorf("type is missing:child process:%s",
				childProcessName)
			return
		}
		childProcess.NextProcess, ok = childProcessMap["next_process"].(map[string]interface{})
		if !ok {
			childProcess.NextProcess = nil
		}
		err = newParentProcess.addNextProcess(childProcess)
		if err != nil {
			return
		}
	}
	return
}

func parseRegistryFile(ctx context.Context, fullPath string) (err error) {
	var (
		data         []byte
		fileTypeList typeList
	)
	if list.Types == nil {
		list.Types = make(map[string]map[string]interface{})
	}
	data, err = os.ReadFile(fullPath)
	if err != nil {
		err = fmt.Errorf("failed to load validation file:full_path:%s:%w",
			fullPath, err)
		return
	}
	if len(data) == 0 {
		utillogging.DebugMessage(ctx, fmt.Sprintf("registry file is empty:full_path:%s", fullPath))
		return
	}
	err = yaml.Unmarshal(data, &fileTypeList)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal validation file:full_path:%s:%w", fullPath, err)
		return
	}
	for fileTypeName := range fileTypeList.Types {
		// Добавляем новую сущность в мапу с конфигами
		if _, exist := list.Types[fileTypeName]; !exist {
			list.Types[fileTypeName] = make(map[string]interface{})
			list.Types[fileTypeName] = fileTypeList.Types[fileTypeName]
			continue
		}
		// При существовании сущности - добавляем новые экземпляры типов
		for objectName, objectData := range fileTypeList.Types[fileTypeName] {
			if _, exist := list.Types[objectName]; !exist {
				list.Types[fileTypeName][objectName] = objectData
			} else {
				// Если экзмепляр существует - перезаписываем его конфиг и пишем debug msg
				utillogging.DebugMessage(ctx,
					fmt.Sprintf("dublicated object - config re-written:object_type:%s:object_name:%s:new config from:%s",
						fileTypeName, objectName, fullPath))
			}
			list.Types[fileTypeName][objectName] = objectData
		}
	}
	return nil
}
