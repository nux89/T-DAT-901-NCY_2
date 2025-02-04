<template>
  <div>
    <div id="chart" style="width: 100%; height: 500px;"></div>
  </div>
</template>

<script setup>
import { onMounted, onUnmounted, ref } from 'vue'
import { createChart } from 'lightweight-charts'
import { InfluxDB } from '@influxdata/influxdb-client'

// Configuration InfluxDB
const influxDB = new InfluxDB({
  url: 'http://localhost:8086',
  token: 'your_influxdb_token'
})

const org = 'your_org'
const bucket = 'crypto_db'
const queryApi = influxDB.getQueryApi(org)

// Fonction pour récupérer les données depuis InfluxDB
async function fetchCandleData() {
  const fluxQuery = `
    from(bucket: "${bucket}")
      |> range(start: -1h)
      |> filter(fn: (r) => r["_measurement"] == "CryptoCurrencyCandles")
      |> sort(columns: ["_time"])
  `
  
  try {
    const result = []
    for await (const {values, tableMeta} of queryApi.iterateRows(fluxQuery)) {
      const o = tableMeta.toObject(values)
      // Parsez la chandelle depuis le champ minuteCandle
      const candle = JSON.parse(o.minuteCandle)
      result.push({
        time: Math.floor(new Date(o._time).getTime() / 1000),
        open: parseFloat(candle.openingPrice),
        high: parseFloat(candle.highestPrice),
        low: parseFloat(candle.lowestPrice),
        close: parseFloat(candle.closurePrice)
      })
    }
    return result
  } catch (error) {
    console.error('Error fetching data:', error)
    return []
  }
}

onMounted(async () => {
  const chartOptions = {
    layout: {
      textColor: 'black',
      background: { type: 'solid', color: 'white' }
    },
    timeScale: {
      timeVisible: true,
      secondsVisible: true,
      rightOffset: 5,
      barSpacing: 15,
      fixRightEdge: true,
      fixLeftEdge: true,
      tickMarkFormatter: (time) => {
        const date = new Date(time * 1000);
        return date.toLocaleTimeString();
      }
    },
    grid: {
      vertLines: { visible: true },
      horzLines: { visible: true },
    },
  }
  
  const chart = createChart('chart', chartOptions)

  // Série des chandeliers
  const candlestickSeries = chart.addCandlestickSeries({
    upColor: '#26a69a',
    downColor: '#ef5350',
    borderVisible: false,
    wickUpColor: '#26a69a',
    wickDownColor: '#ef5350'
  })

  // Fonction de mise à jour des données
  async function updateChart() {
    const candleData = await fetchCandleData()
    if (candleData.length > 0) {
      candlestickSeries.setData(candleData)
    }
  }

  // Mise à jour initiale
  await updateChart()

  // Mise à jour toutes les 10 secondes
  const updateInterval = setInterval(updateChart, 10000)

  // Nettoyage à la destruction du composant
  onUnmounted(() => {
    clearInterval(updateInterval)
  })

  chart.timeScale().setVisibleLogicalRange({
    from: 0,
    to: 50
  })
})
</script>
