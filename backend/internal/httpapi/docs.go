package httpapi

import (
	"embed"
	"net/http"

	swaggerFiles "github.com/swaggo/files/v2"
)

//go:embed docs/openapi.yaml
var documentation embed.FS

const swaggerHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Agent Trace API</title><link rel="stylesheet" href="/swagger/swagger-ui.css"></head>
<body><div id="swagger-ui"></div><script src="/swagger/swagger-ui-bundle.js"></script><script>window.onload=function(){SwaggerUIBundle({url:"/openapi.yaml",dom_id:"#swagger-ui",deepLinking:true,validatorUrl:null})}</script></body></html>`

func (a *API) documentation() {
	a.mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		raw, err := documentation.ReadFile("docs/openapi.yaml")
		if err != nil {
			writeError(w, 500, "internal_error", "Documentation is unavailable")
			return
		}
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		_, _ = w.Write(raw)
	})
	a.mux.HandleFunc("GET /swagger/{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(swaggerHTML))
	})
	a.mux.Handle("GET /swagger/{asset...}", http.StripPrefix("/swagger/", http.FileServer(http.FS(swaggerFiles.FS))))
}
