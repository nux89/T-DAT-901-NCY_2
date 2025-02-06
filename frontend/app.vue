<template>
  <div class="container">
    <h1>Crypto Trading Chart</h1>
    <div class="chart-container">
      <div class="button-group">
        <button 
          v-for="crypto in cryptos" 
          :key="crypto"
          @click="changeCrypto(crypto)"
          :class="{ active: currentCrypto === crypto }"
        >
          {{ crypto }}
        </button>
      </div>
      <div id="chart" ref="chartContainer"></div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import { createChart } from 'lightweight-charts'

const chartContainer = ref(null)
const chart = ref(null)
const candlestickSeries = ref(null)
const currentCrypto = ref('BTC')
const cryptos = ['BTC', 'ETH', 'SOL']
let updateInterval

const changeCrypto = async (crypto) => {
  console.log(`Changing to crypto: ${crypto}`)
  currentCrypto.value = crypto
  await updateChartData()
}

const fetchCryptoData = async (symbol) => {
  try {
    console.log(`Fetching data for ${symbol}...`)
    const response = await fetch(`http://localhost:8000/crypto/${symbol}`)
    
    if (!response.ok) {
      throw new Error(`HTTP error! status: ${response.status}`)
    }
    
    const data = await response.json()
    console.log('Raw data from API:', data)
    
    if (!Array.isArray(data) || data.length === 0) {
      console.warn('No data received from API')
      return []
    }

    // Transformer et s'assurer que les timestamps sont uniques
    const chartData = data
      .map(item => ({
        time: Math.floor(item.time), // Pas besoin de diviser par 1000 car déjà en secondes
        open: parseFloat(item.open),
        high: parseFloat(item.high),
        low: parseFloat(item.low),
        close: parseFloat(item.close)
      }))
      .sort((a, b) => a.time - b.time)
      .filter((item, index, self) => 
        index === 0 || item.time !== self[index - 1].time
      )

    console.log('First candle:', chartData[0])
    console.log('Last candle:', chartData[chartData.length - 1])
    console.log('Total candles:', chartData.length)
    
    return chartData

  } catch (error) {
    console.error('Error fetching data:', error)
    return []
  }
}

const initChart = () => {
  if (!chartContainer.value) {
    console.error('Chart container not found')
    return
  }

  console.log('Initializing chart...')
  
  chart.value = createChart(chartContainer.value, {
    width: 800,
    height: 400,
    layout: {
      background: { color: '#ffffff' },
      textColor: '#333',
    },
    grid: {
      vertLines: { color: '#f0f0f0' },
      horzLines: { color: '#f0f0f0' },
    },
    timeScale: {
      timeVisible: true,
      secondsVisible: false,
    },
  })

  // Utiliser candlestickSeries au lieu de lineSeries
  candlestickSeries.value = chart.value.addCandlestickSeries({
    upColor: '#26a69a',
    downColor: '#ef5350',
    borderVisible: false,
    wickUpColor: '#26a69a',
    wickDownColor: '#ef5350'
  })

  console.log('Chart initialized')
}

const updateChartData = async () => {
  if (!candlestickSeries.value) {
    console.error('Candlestick series not initialized')
    return
  }

  try {
    const data = await fetchCryptoData(currentCrypto.value)
    console.log(`Updating chart with ${data.length} candles`)
    
    if (data.length > 0) {
      candlestickSeries.value.setData(data)
      chart.value.timeScale().fitContent()
      console.log('Chart data updated')
    } else {
      console.warn('No data to update chart')
    }
  } catch (error) {
    console.error('Error updating chart:', error)
  }
}

onMounted(() => {
  console.log('Component mounted')
  initChart()
  updateChartData()
  updateInterval = setInterval(updateChartData, 10000)
})

onUnmounted(() => {
  if (updateInterval) {
    clearInterval(updateInterval)
  }
  if (chart.value) {
    chart.value.remove()
  }
})
</script>

<style scoped>
.container {
  max-width: 1200px;
  margin: 0 auto;
  padding: 20px;
}

h1 {
  text-align: center;
  margin-bottom: 30px;
  color: #333;
}

.chart-container {
  background: white;
  padding: 20px;
  border-radius: 8px;
  box-shadow: 0 2px 4px rgba(0,0,0,0.1);
}

.button-group {
  margin-bottom: 20px;
  display: flex;
  gap: 10px;
  justify-content: center;
}

button {
  padding: 8px 16px;
  border: 1px solid #ddd;
  border-radius: 4px;
  background: white;
  cursor: pointer;
  transition: all 0.3s;
}

button:hover {
  background: #f0f0f0;
}

button.active {
  background: #2962FF;
  color: white;
  border-color: #2962FF;
}

#chart {
  width: 800px !important;
  height: 400px !important;
  margin: 0 auto;
}
</style>
