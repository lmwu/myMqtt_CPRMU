package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
)

type CPTelemetry struct {
	DeviceID        string  `json:"device_id"`
	StationName     string  `json:"station_name"`
	Lat             float64 `json:"lat"`
	Lng             float64 `json:"lng"`
	PipePotentialMV float64 `json:"pipe_potential_mv"` // 結構物電位 (mV vs Zn 鋅參考電極)
	BattMV          float64 `json:"batt_mv"`           // 電池電壓 (mV)
	CSQ             int     `json:"csq"`               // 訊號強度
	ReceivedAt      string  `json:"received_at"`
}

// 海大小艇碼頭海上定置測試樁固定座標表
var keelungStations = map[string]struct {
	Name string
	Lat  float64
	Lng  float64
}{
	"KL_RMU_01": {Name: "基隆海大小艇碼頭測試樁 #1", Lat: 25.1526084719379, Lng: 121.77616450558496},
	"KL_RMU_02": {Name: "基隆海大小艇碼頭測試樁 #2", Lat: 25.153594186836674, Lng: 121.77499506246342},
}

var (
	dataMutex      sync.RWMutex
	latestStations = make(map[string]CPTelemetry)
)

type CPHook struct{ mqtt.HookBase }

func (h *CPHook) ID() string          { return "keelung-cp-hook" }
func (h *CPHook) Provides(b byte) bool { return b == mqtt.OnPublish }

func (h *CPHook) OnPublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	var record CPTelemetry
	if err := json.Unmarshal(pk.Payload, &record); err == nil && record.DeviceID != "" {
		record.ReceivedAt = time.Now().Format("2006-01-02 15:04:05")

		if preset, ok := keelungStations[record.DeviceID]; ok {
			record.StationName = preset.Name
			record.Lat = preset.Lat
			record.Lng = preset.Lng
		} else if record.Lat == 0 && record.Lng == 0 {
			record.StationName = record.DeviceID
			record.Lat = 25.1480
			record.Lng = 121.7450
		}

		dataMutex.Lock()
		latestStations[record.DeviceID] = record
		dataMutex.Unlock()

		log.Printf("[收到數據] %s | 電位: +%.1f mV (vs Zn) | 電池: %.0f mV | CSQ: %d\n",
			record.StationName, record.PipePotentialMV, record.BattMV, record.CSQ)
	}
	return pk, nil
}

func main() {
	// 預設示範點位 (收到真實數據後立即覆蓋)
	latestStations["KL_RMU_01"] = CPTelemetry{
		DeviceID:        "KL_RMU_01",
		StationName:     "基隆海大小艇碼頭測試樁 #1 (等待連線)",
		Lat:             25.1526084719379,
		Lng:             121.77616450558496,
		PipePotentialMV: 145.0, // +145 mV vs Zn 代表保護良好
		BattMV:          4100,
		CSQ:             24,
		ReceivedAt:      "預設示範數據",
	}
	latestStations["KL_RMU_02"] = CPTelemetry{
		DeviceID:        "KL_RMU_02",
		StationName:     "基隆海大小艇碼頭測試樁 #2 (等待連線)",
		Lat:             25.153594186836674,
		Lng:             121.77499506246342,
		PipePotentialMV: 145.0, // +145 mV vs Zn 代表保護良好
		BattMV:          4100,
		CSQ:             24,
		ReceivedAt:      "預設示範數據",
	}

	// 1. 啟動 MQTT Broker (Port 8888，無須帳號密碼認證)
	mqttServer := mqtt.New(nil)
	// 掛載 AllowHook 明確允許所有匿名設備連線與發佈
	_ = mqttServer.AddHook(new(auth.AllowHook), nil)
	_ = mqttServer.AddHook(new(CPHook), nil)
	_ = mqttServer.AddListener(listeners.NewTCP(listeners.Config{ID: "t1", Address: ":8888"}))
	go mqttServer.Serve()
	log.Println("🚀 MQTT Broker (免認證模式) 啟動於 Port 8888")

	// 2. 啟動 WebGIS Server (Port 8083)
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, webGisHTML)
	})
	http.HandleFunc("/api/stations", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		dataMutex.RLock()
		list := make([]CPTelemetry, 0, len(latestStations))
		for _, st := range latestStations {
			list = append(list, st)
		}
		dataMutex.RUnlock()
		json.NewEncoder(w).Encode(list)
	})

	go http.ListenAndServe(":8083", nil)
	log.Println("🗺️  基隆港 WebGIS 啟動於 Port 8083")

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs
	mqttServer.Close()
}

const webGisHTML = `
<!DOCTYPE html>
<html lang="zh-TW">
<head>
<meta charset="UTF-8">
<title>基隆港陰極保護 (CP) 監控 WebGIS</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<style>
  html, body, #map { margin: 0; padding: 0; width: 100%; height: 100%; font-family: "Microsoft JhengHei", sans-serif; }
  .info-box {
    position: absolute; top: 12px; left: 55px; z-index: 1000;
    background: rgba(18, 26, 34, 0.9); color: #fff; padding: 10px 16px;
    border-radius: 6px; border-left: 4px solid #00bcd4;
  }
  .cp-tag {
    padding: 4px 8px; border-radius: 5px; color: #fff; font-weight: bold; font-size: 12px;
    text-align: center; white-space: nowrap; border: 2px solid #fff; box-shadow: 0 2px 6px rgba(0,0,0,0.5);
  }
  .ok { background: #2e7d32; }
  .warn { background: #c62828; }
</style>
</head>
<body>
<div class="info-box">
  <b>基隆港海上定置測試樁 - 陰極保護監控</b><br>
  <small>海水中碳鋼保護準則：≤ +250 mV (vs 鋅參考電極 Zn)</small>
</div>
<div id="map"></div>
<script>
  const nlscEMAP = L.tileLayer('https://wmts.nlsc.gov.tw/wmts/EMAP/default/GoogleMapsCompatible/{z}/{y}/{x}', { maxZoom: 19 });
  const nlscPHOTO = L.tileLayer('https://wmts.nlsc.gov.tw/wmts/PHOTO2/default/GoogleMapsCompatible/{z}/{y}/{x}', { maxZoom: 19 });

  const map = L.map('map', { center: [25.1480, 121.7450], zoom: 15, layers: [nlscEMAP] });
  L.control.layers({ "NLSC 電子地圖": nlscEMAP, "NLSC 航照正射圖": nlscPHOTO }).addTo(map);

  const markers = {};
  async function refresh() {
    const res = await fetch('/api/stations');
    const stations = await res.json();
    stations.forEach(st => {
      // 海水中鋅參考電極 (Zn) 保護基準：結構物電位 <= +250 mV 為保護達標
      const isSafe = st.pipe_potential_mv <= 250;
      const sign = st.pipe_potential_mv >= 0 ? '+' : '';
      const icon = L.divIcon({
        className: '',
        html: '<div class="cp-tag ' + (isSafe ? 'ok' : 'warn') + '">' + st.device_id + '<br>' + sign + st.pipe_potential_mv.toFixed(1) + ' mV</div>',
        iconSize: [110, 42], iconAnchor: [55, 21]
      });
      const popup = '<b>' + st.station_name + '</b><br>' +
                    '結構物電位：<b>' + sign + st.pipe_potential_mv.toFixed(1) + ' mV (vs Zn)</b><br>' +
                    '狀態：' + (isSafe ? '<span style="color:green">保護正常 (≤ +250mV)</span>' : '<span style="color:red">欠保護警告 (> +250mV)</span>') + '<br>' +
                    '電池電壓：' + st.batt_mv + ' mV<br>' +
                    '訊號強度：CSQ ' + st.csq + '<br>' +
                    '更新時間：' + st.received_at;

      if (markers[st.device_id]) {
        markers[st.device_id].setIcon(icon).setPopupContent(popup);
      } else {
        markers[st.device_id] = L.marker([st.lat, st.lng], { icon }).addTo(map).bindPopup(popup);
      }
    });
  }
  setInterval(refresh, 3000);
  refresh();
</script>
</body>
</html>
`