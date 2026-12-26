package egress

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// LocationInfo 表示公网出口 IP 对应的地理位置信息。
type LocationInfo struct {
	Country     string `json:"country"`
	CountryCode string `json:"countryCode"`
	City        string `json:"city"`
	Flag        string `json:"flag"`
}

// PublicIPSnapshot 缓存最近一次探测成功的公网 IP 与地理位置。
type PublicIPSnapshot struct {
	IP        string       `json:"ip"`
	Location  LocationInfo `json:"location"`
	UpdatedAt time.Time    `json:"updated_at"`
}

// UnknownLocation 返回未知位置默认值。
func UnknownLocation() LocationInfo {
	return LocationInfo{
		Country:     "Unknown",
		CountryCode: "UN",
		City:        "",
		Flag:        "🌐",
	}
}

// ProbePublicIP 通过给定 HTTP 客户端探测当前出口公网 IP。
func ProbePublicIP(ctx context.Context, client *http.Client) string {
	if client == nil {
		client = http.DefaultClient
	}
	endpoints := []struct {
		url    string
		isJSON bool
	}{
		{"https://api.ipify.org?format=json", true},
		{"https://ifconfig.me/ip", false},
		{"https://api4.my-ip.io/v2/ip.json", true},
		{"https://httpbin.org/ip", true},
	}

	for _, ep := range endpoints {
		reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, ep.url, nil)
		if err != nil {
			cancel()
			continue
		}
		req.Header.Set("User-Agent", "curl/8.5.0")

		resp, err := client.Do(req)
		if err != nil {
			cancel()
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		cancel()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			continue
		}

		if !ep.isJSON {
			ip := strings.TrimSpace(string(raw))
			if ip != "" && len(ip) <= 64 && !strings.ContainsAny(ip, "<> \t\r\n") {
				return ip
			}
			continue
		}

		var data map[string]any
		if json.Unmarshal(raw, &data) == nil {
			if ip, ok := data["ip"].(string); ok && strings.TrimSpace(ip) != "" {
				return strings.TrimSpace(strings.Split(ip, ",")[0])
			}
			if origin, ok := data["origin"].(string); ok && strings.TrimSpace(origin) != "" {
				return strings.TrimSpace(strings.Split(origin, ",")[0])
			}
		}
	}
	return ""
}

// ProbeLocation 查询指定公网 IP 的国家、城市与国旗图标。
func ProbeLocation(ctx context.Context, client *http.Client, ip string) LocationInfo {
	ip = strings.TrimSpace(ip)
	if ip == "" || ip == "Unknown" {
		return UnknownLocation()
	}
	if client == nil {
		client = http.DefaultClient
	}

	safeIP := url.PathEscape(ip)

	// 优先尝试 HTTPS 接口 ipwho.is，失败回退至 ip-api.com
	if loc, ok := queryIPWhoIs(ctx, client, safeIP); ok {
		return loc
	}
	if loc, ok := queryIPAPI(ctx, client, safeIP); ok {
		return loc
	}
	return UnknownLocation()
}

func queryIPWhoIs(ctx context.Context, client *http.Client, safeIP string) (LocationInfo, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "https://ipwho.is/"+safeIP, nil)
	if err != nil {
		return LocationInfo{}, false
	}
	req.Header.Set("User-Agent", "curl/8.5.0")
	resp, err := client.Do(req)
	if err != nil {
		return LocationInfo{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return LocationInfo{}, false
	}
	var payload struct {
		Success     bool   `json:"success"`
		Country     string `json:"country"`
		CountryCode string `json:"country_code"`
		City        string `json:"city"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&payload); err != nil || !payload.Success {
		return LocationInfo{}, false
	}
	code := strings.ToUpper(strings.TrimSpace(payload.CountryCode))
	if code == "" {
		code = "UN"
	}
	country := strings.TrimSpace(payload.Country)
	if country == "" {
		country = "Unknown"
	}
	return LocationInfo{
		Country:     country,
		CountryCode: code,
		City:        strings.TrimSpace(payload.City),
		Flag:        countryCodeToFlag(code),
	}, true
}

func queryIPAPI(ctx context.Context, client *http.Client, safeIP string) (LocationInfo, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://ip-api.com/json/"+safeIP, nil)
	if err != nil {
		return LocationInfo{}, false
	}
	req.Header.Set("User-Agent", "curl/8.5.0")
	resp, err := client.Do(req)
	if err != nil {
		return LocationInfo{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return LocationInfo{}, false
	}
	var payload struct {
		Status      string `json:"status"`
		Country     string `json:"country"`
		CountryCode string `json:"countryCode"`
		City        string `json:"city"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&payload); err != nil || payload.Status == "fail" {
		return LocationInfo{}, false
	}
	code := strings.ToUpper(strings.TrimSpace(payload.CountryCode))
	if code == "" {
		code = "UN"
	}
	country := strings.TrimSpace(payload.Country)
	if country == "" {
		country = "Unknown"
	}
	return LocationInfo{
		Country:     country,
		CountryCode: code,
		City:        strings.TrimSpace(payload.City),
		Flag:        countryCodeToFlag(code),
	}, true
}

func countryCodeToFlag(code string) string {
	if len(code) != 2 {
		return "🌐"
	}
	c0, c1 := code[0], code[1]
	if c0 < 'A' || c0 > 'Z' || c1 < 'A' || c1 > 'Z' {
		return "🌐"
	}
	r0 := rune(0x1F1E6 + int(c0-'A'))
	r1 := rune(0x1F1E6 + int(c1-'A'))
	return string([]rune{r0, r1})
}
