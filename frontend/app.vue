<template>
  <div>
    <div id="chart" style="width: 100%; height: 500px;"></div>
  </div>
</template>

<script setup>
import { onMounted, onUnmounted, ref } from 'vue'
import { createChart } from 'lightweight-charts'

// Fonction améliorée pour calculer la moyenne mobile
function calculateSMA(data, periods) {
  const sma = []
  if (!data || data.length === 0) return sma
  
  for (let i = 0; i < data.length; i++) {
    if (i < periods - 1) {
      continue // Skip jusqu'à avoir assez de données
    }
    let sum = 0
    for (let j = 0; j < periods; j++) {
      if (!data[i - j] || typeof data[i - j].close !== 'number') {
        sum = null
        break
      }
      sum += data[i - j].close
    }
    if (sum !== null && data[i] && data[i].time) {
      sma.push({
        time: data[i].time,
        value: sum / periods
      })
    }
  }
  return sma
}

onMounted(() => {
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

  // Séries pour les moyennes mobiles
  const sma20Series = chart.addLineSeries({
    color: '#2962FF',
    lineWidth: 2,
    title: 'SMA 20',
  })

  const sma50Series = chart.addLineSeries({
    color: '#FF6B6B',
    lineWidth: 2,
    title: 'SMA 50',
  })

  let currentCandle = {
    open: null,
    high: null,
    low: null,
    close: null,
    time: null
  }

  let candleHistory = []
  let currentCandleStartTime = Math.floor(Date.now() / 1000)
  const CANDLE_DURATION = 30

  // Générer données historiques
  const initialData = []
  const currentTime = Math.floor(Date.now() / 1000)
  
  // S'assurer d'avoir au moins 50 chandeliers pour la SMA50
  for (let i = 50; i > 0; i--) {
    const basePrice = 10
    const time = currentTime - (i * CANDLE_DURATION)
    const candle = {
      time: time,
      open: basePrice + Math.random(),
      high: basePrice + 1 + Math.random(),
      low: basePrice - 1 + Math.random(),
      close: basePrice + Math.random()
    }
    initialData.push(candle)
    candleHistory.push(candle)
  }

  // Définir les données initiales
  candlestickSeries.setData(initialData)

  // Calculer et définir les SMA initiales seulement si nous avons assez de données
  const sma20Data = calculateSMA(candleHistory, 20)
  const sma50Data = calculateSMA(candleHistory, 50)
  
  if (sma20Data.length > 0) sma20Series.setData(sma20Data)
  if (sma50Data.length > 0) sma50Series.setData(sma50Data)

  const updateInterval = setInterval(() => {
    const newPrice = 10 + Math.random() * 2
    const currentTime = Math.floor(Date.now() / 1000)

    if (currentTime >= currentCandleStartTime + CANDLE_DURATION) {
      if (currentCandle.open !== null) {
        candlestickSeries.update(currentCandle)
        candleHistory.push(currentCandle)

        // Garder l'historique à une taille raisonnable
        if (candleHistory.length > 100) {
          candleHistory = candleHistory.slice(-100)
        }

        // Mettre à jour les SMA seulement si nous avons assez de données
        const sma20 = calculateSMA(candleHistory, 20)
        const sma50 = calculateSMA(candleHistory, 50)
        
        if (sma20.length > 0) {
          sma20Series.update(sma20[sma20.length - 1])
        }
        if (sma50.length > 0) {
          sma50Series.update(sma50[sma50.length - 1])
        }
      }

      currentCandleStartTime = currentTime - (currentTime % CANDLE_DURATION)
      currentCandle = {
        open: newPrice,
        high: newPrice,
        low: newPrice,
        close: newPrice,
        time: currentCandleStartTime
      }
    } else {
      if (currentCandle.open === null) {
        currentCandle = {
          open: newPrice,
          high: newPrice,
          low: newPrice,
          close: newPrice,
          time: currentCandleStartTime
        }
      } else {
        currentCandle.high = Math.max(currentCandle.high, newPrice)
        currentCandle.low = Math.min(currentCandle.low, newPrice)
        currentCandle.close = newPrice
        
        candlestickSeries.update(currentCandle)
      }
    }
  }, 1000)

  onUnmounted(() => {
    clearInterval(updateInterval)
  })

  chart.timeScale().setVisibleLogicalRange({
    from: 0,
    to: 50
  })
})
</script>
