package web

import _ "embed"

// DashboardHTML 内嵌单页实时监控面板静态资源。
//
//go:embed dashboard.html
var DashboardHTML []byte
