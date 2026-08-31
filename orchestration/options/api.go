package options

type APIConfig struct {
	Name               string `json:"name"`
	Port               string `json:"port"`
	MaxRequestBodySize string `json:"max_request_body_size" default:"10485760"` // 10 MB
	ReadBufferSize     string `json:"read_buffer_size" default:"16384"`
	ReadTimeout        string `json:"read_timeout" default:"1s"`
	WriteTimeout       string `json:"write_timeout" default:"1s"`
	IdleTimeout        string `json:"idle_timeout" default:"10s"`
}

type MethodParams struct {
	Type   string            `json:"type"`
	Params map[string]string `json:"params"`
}

type APIHandlerConfig struct {
	Name       string `json:"name"`
	URI        string `json:"uri"`
	MethodType string `json:"method_type"`
}
