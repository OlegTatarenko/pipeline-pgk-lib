package options

type HealthHandlerConfig struct {
	Name      string `json:"name" yaml:"name"`
	URI       string `json:"uri" yaml:"uri"`
	CheckType string `json:"check_type" yaml:"check_type"` // "liveness" или "readiness"
}
