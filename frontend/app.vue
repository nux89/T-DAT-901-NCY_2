<template>
  <div>
    <div id="chart" style="width: 100%; height: 500px;"></div>
  </div>
</template>

<script setup>
import { onMounted, onUnmounted } from 'vue'
import { createChart } from 'lightweight-charts'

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
      tickMarkFormatter: (time) => {
        const date = new Date(time * 1000);
        return date.toLocaleTimeString();
      }
    },
    grid: {
      vertLines: {
        visible: true,
      },
      horzLines: {
        visible: true,
      },
    },
  }
  
  const chart = createChart('chart', chartOptions)

  const candlestickSeries = chart.addCandlestickSeries({
    upColor: '#26a69a',
    downColor: '#ef5350',
    borderVisible: false,
    wickUpColor: '#26a69a',
    wickDownColor: '#ef5350'
  })

  let currentCandle = {
    open: null,
    high: null,
    low: null,
    close: null,
    time: null
  }

  let currentCandleStartTime = Math.floor(Date.now() / 1000)
  const CANDLE_DURATION = 60

  const initialData = []
  const currentTime = Math.floor(Date.now() / 1000)
  for (let i = 10; i > 0; i--) {
    const basePrice = 10
    const time = currentTime - (i * CANDLE_DURATION)
    initialData.push({
      time: time,
      open: basePrice + Math.random(),
      high: basePrice + 1 + Math.random(),
      low: basePrice - 1 + Math.random(),
      close: basePrice + Math.random()
    })
  }
  candlestickSeries.setData(initialData)

  const updateInterval = setInterval(() => {
    const newPrice = 10 + Math.random() * 2

    const currentTime = Math.floor(Date.now() / 1000)

    if (currentTime >= currentCandleStartTime + CANDLE_DURATION) {
      if (currentCandle.open !== null) {
        candlestickSeries.update(currentCandle)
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

  chart.timeScale().setRightOffset(5)
})
</script>
