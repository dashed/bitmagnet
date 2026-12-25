package webui

type Config struct {
	DefaultFrontend string `validate:"omitempty,oneof=angular react"`
	// JSONOperations names what the React app asks over the JSON API of the Rust port instead of GraphQL, for
	// example "version,searchTorrents". That API has to be there under the same host.
	JSONOperations string
}

func NewDefaultConfig() Config {
	return Config{
		DefaultFrontend: defaultFrontendAngular,
	}
}
