<template>
  <div class="dashboard-container">
    <!-- 顶部标题 -->
    <div class="header">
      <h1> Gmall 实时交易监控指挥中心</h1>
      <div class="time">{{ currentTime }}</div>
    </div>

    <!-- 主体内容：三栏布局 -->
    <div class="main-content">
      <!-- 左侧栏 -->
      <div class="column left-col">
        <!-- 1. 今日订单 -->
        <div class="panel">
          <h3> 今日订单时段统计</h3>
          <div class="chart-box">
            <div ref="todayChartRef" style="width: 100%; height: 100%;"></div>
          </div>
        </div>
        <!-- 2. 快递占比 -->
        <div class="panel">
          <h3> 物流快递占比</h3>
          <div class="chart-box">
            <div ref="courierChartRef" style="width: 100%; height: 100%;"></div>
          </div>
        </div>
        <!-- 3. 渠道质量 -->
        <div class="panel">
          <h3> 渠道用户质量分析</h3>
          <div class="chart-box">
            <div ref="radarChartRef" style="width: 100%; height: 100%;"></div>
          </div>
        </div>
      </div>

      <!-- 中间栏 -->
      <div class="column center-col">
        <!-- 4. 中国地图 + 排名 -->
        <div class="panel map-panel">
          <div class="map-container">
            <div ref="mapChartRef" style="width: 100%; height: 100%;"></div>

            <div class="map-controls" v-if="mapLoaded">
              <button @click="zoomIn" title="放大">+</button>
              <button @click="zoomOut" title="缩小">-</button>
              <button @click="resetZoom" title="重置">↺</button>
            </div>

            <div class="ranking-list" v-if="top10List.length > 0">
              <h4> 省份订单 TOP10</h4>
              <ul>
                <li v-for="(item, index) in top10List" :key="index">
                  <span :class="['rank-num', index < 3 ? 'top3' : '']">{{ index + 1 }}</span>
                  <span class="province">{{ item.name }}</span>
                  <span class="val">{{ item.value }}</span>
                </li>
              </ul>
            </div>
          </div>
        </div>

        <!-- 5. 月度走势 -->
        <div class="panel">
          <h3> 本月订单交易走势</h3>
          <div class="chart-box">
            <div ref="trendChartRef" style="width: 100%; height: 100%;"></div>
          </div>
        </div>
      </div>

      <!-- 右侧栏 -->
      <div class="column right-col">
        <!-- 6. 商品售出 -->
        <div class="panel">
          <h3> 各类商品售出情况</h3>
          <div class="chart-box">
            <div ref="categoryChartRef" style="width: 100%; height: 100%;"></div>
          </div>
        </div>
        <!-- 7. 营收变化 -->
        <div class="panel">
          <h3> 地区营收 Top5</h3>
          <div class="chart-box">
            <div ref="revenueChartRef" style="width: 100%; height: 100%;"></div>
          </div>
        </div>
        <!-- 8. 费用占比 -->
        <div class="panel">
          <h3> 各省份运营费用占比</h3>
          <div class="chart-box">
            <div ref="feeChartRef" style="width: 100%; height: 100%;"></div>
          </div>
        </div>
      </div>
    </div>

    <!-- 加载指示器 -->
    <div v-if="!loaded" class="loading-overlay">
      <div class="loading-spinner"></div>
      <div class="loading-text">系统初始化中...</div>
    </div>
  </div>
</template>

<script>
import { ref, onMounted, onBeforeUnmount, nextTick } from 'vue'
import axios from 'axios'
import * as echarts from 'echarts'

export default {
  name: 'Dashboard',
  setup() {
    // --- 状态 ---
    const loaded = ref(false)
    const mapLoaded = ref(false)
    const currentTime = ref('')
    const top10List = ref([])

    // --- DOM Refs ---
    const mapChartRef = ref(null)
    const todayChartRef = ref(null)
    const courierChartRef = ref(null)
    const radarChartRef = ref(null)
    const trendChartRef = ref(null)
    const categoryChartRef = ref(null)
    const revenueChartRef = ref(null)
    const feeChartRef = ref(null)

    // --- Chart Instances (不再每次销毁，而是复用) ---
    const chartInstances = {
      map: null,
      today: null,
      courier: null,
      radar: null,
      trend: null,
      category: null,
      revenue: null,
      fee: null
    }

    const currentZoom = ref(1.2)

    // --- 地图控制 ---
    const zoomIn = () => {
      if (chartInstances.map) {
        currentZoom.value = Math.min(currentZoom.value * 1.2, 5)
        chartInstances.map.setOption({ series: [{ zoom: currentZoom.value }] })
      }
    }
    const zoomOut = () => {
      if (chartInstances.map) {
        currentZoom.value = Math.max(currentZoom.value * 0.8, 1)
        chartInstances.map.setOption({ series: [{ zoom: currentZoom.value }] })
      }
    }
    const resetZoom = () => {
      if (chartInstances.map) {
        currentZoom.value = 1.2
        chartInstances.map.setOption({ series: [{ zoom: currentZoom.value }] })
      }
    }

    // --- 通用渲染函数 (实现动画的关键) ---
    const renderChart = (domRef, instanceKey, option) => {
      if (!domRef.value) return

      // 1. 如果实例不存在，初始化
      if (!chartInstances[instanceKey]) {
        chartInstances[instanceKey] = echarts.init(domRef.value)
      }

      // 2. 调用 setOption 更新数据，ECharts 会自动处理过渡动画
      // notMerge: false (默认) 表示合并数据，实现动画
      chartInstances[instanceKey].setOption(option)
    }

    // --- 更新所有图表 ---
    const updateAllCharts = (data) => {
      // 1. 今日订单
      renderChart(todayChartRef, 'today', {
        title: { show: false },
        tooltip: { trigger: 'axis', formatter: '{b}: {c}单' },
        grid: { left: '3%', right: '10%', bottom: '3%', top: '10%', containLabel: true },
        xAxis: { type: 'value', axisLabel: { color: '#ccc' }, splitLine: { lineStyle: { color: '#444' } } },
        yAxis: { type: 'category', data: data.today_stats.labels, axisLabel: { color: '#ccc' }, axisLine: { show: false }, axisTick: { show: false } },
        series: [{ name: '订单量', type: 'bar', data: data.today_stats.data, itemStyle: { color: '#36a2eb' }, label: { show: true, position: 'right', color: '#fff' }, animationDuration: 1000 }]
      })

      // 2. 快递占比 (Top 7)
      let courierData = data.courier_stats.labels.map((l, i) => ({ name: l, value: data.courier_stats.data[i] }))
          .sort((a, b) => b.value - a.value)
      let finalCourier = courierData.length > 7 ? [...courierData.slice(0, 7), { name: '其他', value: courierData.slice(7).reduce((s, i) => s + i.value, 0) }] : courierData

      renderChart(courierChartRef, 'courier', {
        tooltip: { trigger: 'item', formatter: '{b}: {c} ({d}%)', backgroundColor: 'rgba(0,0,0,0.8)', borderColor: '#00eaff' },
        legend: { type: 'scroll', orient: 'vertical', right: 0, top: 'center', textStyle: { color: '#ccc' } },
        series: [{
          name: '快递占比', type: 'pie', radius: ['40%', '70%'], center: ['40%', '50%'],
          data: finalCourier,
          itemStyle: { borderRadius: 5, borderColor: '#0b1120', borderWidth: 2 },
          label: { show: false },
          emphasis: { label: { show: true, fontSize: 14, fontWeight: 'bold', color: '#fff' } },
          color: ['#FF6384', '#36A2EB', '#FFCE56', '#4BC0C0', '#9966FF', '#FF9F40', '#C9CBCF', '#999']
        }]
      })

      // 3. 雷达图
      renderChart(radarChartRef, 'radar', {
        tooltip: { trigger: 'item' },
        radar: { indicator: data.channel_radar.labels.map(l => ({ name: l, max: 100 })), center: ['50%', '50%'], radius: '65%', axisName: { color: '#ccc' }, splitLine: { lineStyle: { color: '#444' } }, splitArea: { show: false } },
        series: [{ type: 'radar', data: data.channel_radar.datasets.map((d, i) => ({ name: d.label, value: d.data, areaStyle: { color: i===0?'rgba(255,99,132,0.2)':'rgba(54,162,235,0.2)' }, itemStyle: { color: i===0?'#FF6384':'#36A2EB' } })) }]
      })

      // 4. 地图
      const mapData = data.map_data.map(item => ({
        name: item.name.replace(/省|市|自治区|特别行政区|壮族|回族|维吾尔/g, ''),
        value: Number(item.value) || 0
      }))
      const maxVal = Math.max(...mapData.map(d => d.value), 1000)

      renderChart(mapChartRef, 'map', {
        tooltip: { trigger: 'item', formatter: p => `${p.name}<br/>订单: <b style="color:#00eaff">${p.value||0}</b>`, backgroundColor: 'rgba(0,0,0,0.8)', borderColor: '#00eaff' },
        visualMap: { min: 0, max: maxVal, left: 'left', top: 'bottom', text: ['高', '低'], inRange: { color: ['#e0ffff', '#006edd'] }, textStyle: { color: '#fff' } },
        series: [{
          type: 'map', map: 'china', roam: true, zoom: currentZoom.value,
          label: { show: true, fontSize: 10, color: '#fff', formatter: p => p.name.length > 3 ? p.name.slice(0,2)+'..' : p.name },
          itemStyle: { areaColor: '#1e375b', borderColor: '#1cccff', borderWidth: 1 },
          emphasis: { itemStyle: { areaColor: '#ffb980' } },
          data: mapData
        }]
      })
      mapLoaded.value = true

      // 5. 趋势图 (动画关键：数据更新后，线条会自动延伸/升高)
      renderChart(trendChartRef, 'trend', {
        tooltip: { trigger: 'axis' },
        legend: { data: ['交易成功', '售后处理', '交易失败'], textStyle: { color: '#ccc' }, top: 5 },
        grid: { left: '3%', right: '4%', bottom: '3%', top: '20%', containLabel: true },
        xAxis: { type: 'category', data: data.trend_stats.labels, axisLabel: { color: '#ccc' }, axisLine: { lineStyle: { color: '#444' } } },
        yAxis: { type: 'value', axisLabel: { color: '#ccc' }, splitLine: { lineStyle: { color: '#444' } } },
        series: [
          { name: '交易成功', type: 'line', data: data.trend_stats.success, smooth: true, itemStyle: { color: '#4bc0c0' }, animationDuration: 1000, animationEasing: 'cubicOut' },
          { name: '售后处理', type: 'line', data: data.trend_stats.after_sale, smooth: true, itemStyle: { color: '#ffcd56' }, animationDuration: 1000 },
          { name: '交易失败', type: 'line', data: data.trend_stats.failed, smooth: true, itemStyle: { color: '#ff6384' }, animationDuration: 1000 }
        ]
      })

      // 6. 商品销量
      renderChart(categoryChartRef, 'category', {
        tooltip: { trigger: 'axis' },
        grid: { left: '3%', right: '4%', bottom: '3%', top: '10%', containLabel: true },
        xAxis: { type: 'category', data: data.category_stats.labels, axisLabel: { color: '#ccc', rotate: 30, interval: 0 }, axisLine: { lineStyle: { color: '#444' } } },
        yAxis: { type: 'value', axisLabel: { color: '#ccc' }, splitLine: { lineStyle: { color: '#444' } } },
        series: [{ name: '销量', type: 'bar', data: data.category_stats.data, itemStyle: { color: '#9966ff' }, animationDuration: 1000 }]
      })

      // 7. 营收 Top5
      let revData = data.revenue_stats.labels.map((l, i) => ({ label: l, rev: data.revenue_stats.revenue[i], growth: data.revenue_stats.growth_rate[i] }))
          .sort((a, b) => b.rev - a.rev).slice(0, 5)
      renderChart(revenueChartRef, 'revenue', {
        tooltip: { trigger: 'axis' },
        legend: { data: ['营收', '增长%'], textStyle: { color: '#ccc' }, top: 5 },
        grid: { left: '3%', right: '4%', bottom: '3%', top: '20%', containLabel: true },
        xAxis: { type: 'category', data: revData.map(d => d.label), axisLabel: { color: '#ccc' }, axisLine: { lineStyle: { color: '#444' } } },
        yAxis: [
          { type: 'value', name: '营收', position: 'left', axisLabel: { color: '#ccc' }, splitLine: { lineStyle: { color: '#444' } } },
          { type: 'value', name: '增长%', position: 'right', axisLabel: { color: '#ff6384' }, splitLine: { show: false } }
        ],
        series: [
          { name: '营收', type: 'bar', data: revData.map(d => d.rev), itemStyle: { color: '#36a2eb' }, yAxisIndex: 0 },
          { name: '增长%', type: 'line', data: revData.map(d => d.growth), itemStyle: { color: '#ff6384' }, yAxisIndex: 1 }
        ]
      })

      // 8. 费用占比
      renderChart(feeChartRef, 'fee', {
        tooltip: { trigger: 'item', formatter: '{b}: {c} ({d}%)' },
        legend: { orient: 'vertical', right: 0, top: 'center', textStyle: { color: '#ccc' } },
        series: [{
          name: '费用', type: 'pie', radius: ['40%', '70%'], center: ['40%', '50%'],
          data: data.fee_stats.labels.map((l, i) => ({ name: l, value: data.fee_stats.data[i] })),
          itemStyle: { borderRadius: 5, borderColor: '#0b1120', borderWidth: 2 },
          label: { show: false }, emphasis: { label: { show: true, fontSize: 14, fontWeight: 'bold', color: '#fff' } },
          color: ['#ff9f40', '#ffcd56', '#4bc0c0', '#c9cbcf', '#36a2eb']
        }]
      })
    }

    // --- 数据获取与轮询 ---
    const getMockData = () => {
      // 简单 Mock，防止后端挂掉白屏
      const len = 30
      const base = Array.from({length: len}, (_, i) => 100 + i*10)
      return {
        today_stats: { labels: ["0-4", "4-8", "8-12", "12-16", "16-20", "20-24"], data: [10,20,50,40,30,10] },
        courier_stats: { labels: ["顺丰", "京东"], data: [100, 80] },
        channel_radar: { labels: ["A", "B", "C", "D"], datasets: [{ label: "Avg", data: [50,50,50,50] }] },
        map_data: [{ name: "北京", value: 1000 }],
        top_10: [{ name: "北京", value: 1000 }],
        trend_stats: { labels: Array.from({length:len}, (_,i)=>`${i+1}`), success: base, after_sale: base.map(v=>v*0.1), failed: base.map(v=>v*0.05) },
        category_stats: { labels: ["A", "B"], data: [100, 200] },
        revenue_stats: { labels: ["A"], revenue: [1000], growth_rate: [10] },
        fee_stats: { labels: ["A"], data: [100] }
      }
    }

    const refreshData = async () => {
      try {
        // 1. 加载地图 (仅首次)
        if (!chartInstances.map) {
          try {
            const res = await axios.get('/map.json')
            echarts.registerMap('china', res.data)
          } catch(e) {
            const res = await axios.get('https://echarts.apache.org/examples/data/asset/geo/china.json')
            echarts.registerMap('china', res.data)
          }
        }

        // 2. 获取数据
        let data
        try {
          const res = await axios.get('http://localhost:8000/api/dashboard/full_data')
          data = res.data
        } catch (e) {
          console.warn("API Error, using mock", e)
          data = getMockData()
        }

        // 3. 更新界面
        top10List.value = data.top_10 || []
        updateAllCharts(data)
        loaded.value = true

        // 4. 窗口适配
        if (!window.resizeListenerAdded) {
          window.addEventListener('resize', () => Object.values(chartInstances).forEach(i => i && i.resize()))
          window.resizeListenerAdded = true
        }
      } catch (err) {
        console.error(err)
      }
    }

    onMounted(() => {
      setInterval(() => { currentTime.value = new Date().toLocaleString() }, 1000)
      refreshData()
      // 每 2 秒轮询一次，配合 ECharts 的 setOption 实现平滑动画
      setInterval(refreshData, 2000)
    })

    onBeforeUnmount(() => {
      Object.values(chartInstances).forEach(i => i && i.dispose())
    })

    return {
      loaded, mapLoaded, currentTime, top10List,
      mapChartRef, todayChartRef, courierChartRef, radarChartRef, trendChartRef, categoryChartRef, revenueChartRef, feeChartRef,
      zoomIn, zoomOut, resetZoom
    }
  }
}
</script>

<style scoped>
/* 样式保持不变，直接复用你之前的 */
* { margin: 0; padding: 0; box-sizing: border-box; }
body { background: #0b1120; color: #fff; font-family: sans-serif; overflow: hidden; }
.dashboard-container { position: fixed; top: 0; left: 0; right: 0; bottom: 0; display: flex; flex-direction: column; padding: 10px; background: linear-gradient(135deg, #0b1120 0%, #1a1f3a 100%); }
.header { height: 60px; background: linear-gradient(90deg, #001529 0%, #003a8c 100%); display: flex; align-items: center; justify-content: center; position: relative; border-radius: 4px; margin-bottom: 10px; flex-shrink: 0; }
.header h1 { font-size: 24px; background: linear-gradient(90deg, #00eaff 0%, #00a8ff 100%); -webkit-background-clip: text; -webkit-text-fill-color: transparent; }
.time { position: absolute; right: 20px; color: #00eaff; font-weight: bold; }
.main-content { flex: 1; display: flex; gap: 10px; overflow: hidden; }
.column { display: flex; flex-direction: column; gap: 10px; height: 100%; }
.left-col, .right-col { flex: 1; min-width: 0; }
.center-col { flex: 2; min-width: 0; }
.panel { background: rgba(16, 26, 48, 0.8); border: 1px solid #2c3e50; border-radius: 8px; padding: 15px; display: flex; flex-direction: column; flex: 1; min-height: 0; position: relative; }
.panel h3 { margin-bottom: 15px; font-size: 16px; border-left: 4px solid #00eaff; padding-left: 10px; flex-shrink: 0; }
.chart-box { flex: 1; min-height: 0; position: relative; }
.map-panel { position: relative; }
.map-container { width: 100%; height: 100%; position: relative; }
.map-controls { position: absolute; top: 15px; right: 15px; display: flex; flex-direction: column; gap: 5px; }
.map-controls button { width: 30px; height: 30px; background: rgba(0,0,0,0.7); border: 1px solid #00eaff; color: #fff; cursor: pointer; }
.ranking-list { position: absolute; top: 15px; left: 15px; background: rgba(0,0,0,0.7); padding: 10px; border-radius: 6px; width: 160px; border: 1px solid rgba(0,234,255,0.3); pointer-events: none; }
.ranking-list h4 { color: #ffeb3b; text-align: center; margin-bottom: 10px; border-bottom: 1px solid #555; padding-bottom: 5px; }
.ranking-list ul { list-style: none; }
.ranking-list li { display: flex; justify-content: space-between; margin-bottom: 5px; font-size: 12px; }
.rank-num { width: 18px; height: 18px; background: #555; border-radius: 50%; text-align: center; margin-right: 5px; }
.rank-num.top3 { background: #ffeb3b; color: #000; }
.val { color: #00eaff; font-weight: bold; }
.loading-overlay { position: fixed; top: 0; left: 0; right: 0; bottom: 0; background: rgba(0,0,0,0.9); display: flex; align-items: center; justify-content: center; z-index: 999; }
.loading-spinner { width: 50px; height: 50px; border: 5px solid #00eaff; border-top-color: transparent; border-radius: 50%; animation: spin 1s linear infinite; }
@keyframes spin { to { transform: rotate(360deg); } }
</style>
