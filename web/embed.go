// Package web holds the dashboard's static files, embedded into the binary.
package web

import "embed"

// FS is the dashboard: index.html and its assets at the root.
//
//go:embed index.html app.js app.css
var FS embed.FS
