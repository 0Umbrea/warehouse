<template>
  <div class="dashboard-container">
    <!-- 顶部标题 -->
    <div class="header">
      <h1>🚀 Gmall 实时交易监控指挥中心</h1>
      <div class="time">{{ currentTime }}</div>
    </div>

    <!-- 主体内容：三栏布局 -->
    <div class="main-content">

      <!-- 左侧栏 (27.5%) -->
      <div class="column left-col">
        <!-- 1. 今日订单 (横向柱状) -->
        <div class="panel">
          <h3>📅 今日订单时段统计</h3>
          <div class="chart-box">
            <Bar v-if="loaded" :data="chartData.todayOrder" :options="horizontalBarOptions" />
          </div>
        </div>
        <!-- 2. 快递占比 (饼图) -->
        <div class="panel">
          <h3>🚚 物流快递占比</h3>
          <div class="chart-box">
            <Pie v-if="loaded" :data="chartData.courier" :options="pieOptions" />
          </div>
        </div>
        <!-- 3. 渠道质量 (雷达图) -->
        <div class="panel">
          <h3>📡 渠道用户质量分析</h3>
          <div class="chart-box">
            <Radar v-if="loaded" :data="chartData.radar" :options="radarOptions" />
          </div>
        </div>
      </div>

      <!-- 中间栏 (45% - 比左右大约 15% 这里的计算是相对的) -->
      <div class="column center-col">
        <!-- 4. 中国地图 + 排名 (60% 高度) -->
        <div class="panel map-panel">
          <div class="map-container">
            <!-- ECharts 地图容器 -->
            <div ref="mapRef" style="width: 100%; height: 100%;"></div>

            <!-- 悬浮的排名列表 -->
            <div class="ranking-list">
              <h4>🏆 省份订单 TOP10</h4>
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

        <!-- 5. 月度走势 (三条折线) (40% 高度) -->
        <div class="panel">
          <h3>📈 本月订单交易走势</h3>
          <div class="chart-box">
            <Line v-if="loaded" :data="chartData.trend" :options="lineOptions" />
          </div>
        </div>
      </div>

      <!-- 右侧栏 (27.5%) -->
      <div class="column right-col">
        <!-- 6. 商品售出 (柱状) -->
        <div class="panel">
          <h3>📦 各类商品售出情况</h3>
          <div class="chart-box">
            <Bar v-if="loaded" :data="chartData.category" :options="barOptions" />
          </div>
        </div>
        <!-- 7. 营收变化 (组合图) -->
        <div class="panel">
          <h3>💰 地区营收与增长率</h3>
          <div class="chart-box">
            <!-- ChartJS 中组合图通常通过 dataset type 指定 -->
            <Bar v-if="loaded" :data="chartData.revenue" :options="comboOptions" />
          </div>
        </div>
        <!-- 8. 费用占比 (饼图) -->
        <div class="panel">
          <h3>💸 各省份运营费用占比</h3>
          <div class="chart-box">
            <Doughnut v-if="loaded" :data="chartData.fee" :options="pieOptions" />
          </div>
        </div>
      </div>

    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, reactive } from 'vue';
import axios from 'axios';
import * as echarts from 'echarts';
import chinaJson from 'https://geo.datav.aliyun.com/areas_v3/bound/100000_full.json'; // 在线地图数据，生产环境建议下载到本地

// 引入 Chart.js 组件
import {
  Chart as ChartJS, Title, Tooltip, Legend, BarElement, CategoryScale, LinearScale,
  PointElement, LineElement, ArcElement, RadialLinearScale, Filler
} from 'chart.js';
import { Bar, Pie, Radar, Line, Doughnut } from 'vue-chartjs';

// 注册组件
ChartJS.register(Title, Tooltip, Legend, BarElement, CategoryScale, LinearScale, PointElement, LineElement, ArcElement, RadialLinearScale, Filler);

// --- 状态定义 ---
const loaded = ref(false);
const currentTime = ref('');
const top10List = ref([]);
const mapRef = ref(null);

// Chart.js 数据结构
const chartData = reactive({
  todayOrder: null,
  courier: null,
  radar: null,
  trend: null,
  category: null,
  revenue: null,
  fee: null
});

// --- ECharts 地图初始化 ---
const initMap = (data) => {
  const myChart = echarts.init(mapRef.value, 'dark'); // 使用暗色主题

  // 注册地图
  axios.get('https://geo.datav.aliyun.com/areas_v3/bound/100000_full.json').then(geoJson => {
    echarts.registerMap('china', geoJson.data);

    const option = {
      backgroundColor: 'transparent',
      tooltip: { trigger: 'item' },
      visualMap: {
        min: 0,
        max: 5000,
        left: 'left',
        top: 'bottom',
        text: ['高', '低'],
        calculable: true,
        inRange: { color: ['#e0ffff', '#006edd'] },
        textStyle: { color: '#fff' }
      },
      series: [{
        name: '订单量',
        type: 'map',
        map: 'china',
        roam: true, // 允许缩放
        label: { show: true, color: '#fff', fontSize: 10 },
        itemStyle: {
          areaColor: '#1e375b',
          borderColor: '#1cccff'
        },
        emphasis: {
          itemStyle: { areaColor: '#ffb980' }
        },
        data: data // [{name: '北京', value: 100}, ...]
      }]
    };
    myChart.setOption(option);

    // 自适应大小
    window.addEventListener('resize', () => myChart.resize());
  });
};

// --- 获取后端数据 ---
const fetchData = async () => {
  try {
    const res = await axios.get('http://localhost:8000/api/dashboard/full_data');
    const d = res.data;

    // 1. 今日订单 (横向)
    chartData.todayOrder = {
      labels: d.today_stats.labels,
      datasets: [{ label: '订单量', data: d.today_stats.data, backgroundColor: '#36a2eb' }]
    };

    // 2. 快递占比
    chartData.courier = {
      labels: d.courier_stats.labels,
      datasets: [{ data: d.courier_stats.data, backgroundColor: ['#FF6384', '#36A2EB', '#FFCE56', '#4BC0C0', '#9966FF'] }]
    };

    // 3. 雷达图
    chartData.radar = {
      labels: d.channel_radar.labels,
      datasets: d.channel_radar.datasets.map((item, idx) => ({
        ...item,
        backgroundColor: idx===0 ? 'rgba(255,99,132,0.2)' : 'rgba(54,162,235,0.2)',
        borderColor: idx===0 ? '#FF6384' : '#36A2EB'
      }))
    };

    // 4. 地图排行
    top10List.value = d.top_10;
    // 初始化地图
    initMap(d.map_data);

    // 5. 趋势图 (3条线)
    chartData.trend = {
      labels: d.trend_stats.labels,
      datasets: [
        { label: '交易成功', data: d.trend_stats.success, borderColor: '#4bc0c0', tension: 0.3 },
        { label: '售后处理', data: d.trend_stats.after_sale, borderColor: '#ffcd56', tension: 0.3 },
        { label: '交易失败', data: d.trend_stats.failed, borderColor: '#ff6384', tension: 0.3 }
      ]
    };

    // 6. 商品分类
    chartData.category = {
      labels: d.category_stats.labels,
      datasets: [{ label: '销量', data: d.category_stats.data, backgroundColor: '#9966ff' }]
    };

    // 7. 营收 (组合图)
    chartData.revenue = {
      labels: d.revenue_stats.labels,
      datasets: [
        { type: 'bar', label: '营收', data: d.revenue_stats.revenue, backgroundColor: '#36a2eb', yAxisID: 'y' },
        { type: 'line', label: '增长率%', data: d.revenue_stats.growth_rate, borderColor: '#ff6384', yAxisID: 'y1' }
      ]
    };

    // 8. 费用
    chartData.fee = {
      labels: d.fee_stats.labels,
      datasets: [{ data: d.fee_stats.data, backgroundColor: ['#ff9f40', '#ffcd56', '#4bc0c0', '#c9cbcf'] }]
    };

    loaded.value = true;
  } catch (e) {
    console.error("加载数据失败", e);
  }
};

onMounted(() => {
  setInterval(() => {
    const now = new Date();
    currentTime.value = now.toLocaleString();
  }, 1000);
  fetchData();
});

// --- Chart Options (通用配置: 暗色模式适配) ---
const commonOptions = {
  responsive: true,
  maintainAspectRatio: false,
  plugins: { legend: { labels: { color: '#fff' } } },
  scales: {
    x: { ticks: { color: '#ccc' }, grid: { color: '#444' } },
    y: { ticks: { color: '#ccc' }, grid: { color: '#444' } }
  }
};

const horizontalBarOptions = { ...commonOptions, indexAxis: 'y' };
const pieOptions = { responsive: true, maintainAspectRatio: false, plugins: { legend: { labels: { color: '#fff' }, position: 'right' } } };
const radarOptions = { responsive: true, maintainAspectRatio: false, scales: { r: { grid: { color: '#444' }, pointLabels: { color: '#fff' } } }, plugins: { legend: { labels: { color: '#fff' } } } };
const lineOptions = { ...commonOptions };
const barOptions = { ...commonOptions };
const comboOptions = {
  ...commonOptions,
  scales: {
    x: { ticks: { color: '#ccc' } },
    y: { type: 'linear', display: true, position: 'left', ticks: { color: '#ccc' } },
    y1: { type: 'linear', display: true, position: 'right', grid: { drawOnChartArea: false }, ticks: { color: '#ff6384' } }
  }
};

</script>

<style lang="scss">
/* 全局暗色背景 */
body { margin: 0; background-color: #0b1120; color: #fff; font-family: 'Helvetica Neue', sans-serif; overflow: hidden; }

.dashboard-container {
  width: 100vw;
  height: 100vh;
  display: flex;
  flex-direction: column;
  padding: 10px;
  box-sizing: border-box;

  .header {
    height: 60px;
    background: url('https://datav.aliyun.com/images/header-bg.png') no-repeat center center;
    background-size: 100% 100%;
    text-align: center;
    position: relative;
    h1 { margin: 0; line-height: 60px; font-size: 24px; letter-spacing: 2px; text-shadow: 0 0 10px #00eaff; }
    .time { position: absolute; right: 20px; top: 20px; font-size: 14px; color: #00eaff; }
  }

  .main-content {
    flex: 1;
    display: flex;
    gap: 10px;
    margin-top: 10px;
    overflow: hidden;

    .column {
      display: flex;
      flex-direction: column;
      gap: 10px;
    }

    /* 左右各占 27.5% */
    .left-col, .right-col { flex: 2.75; }
    /* 中间占 45% (比左右大约 60% vs 100% 相对比例, 这里用 flex 权重控制) */
    .center-col { flex: 4.5; }

    .panel {
      background: rgba(16, 26, 48, 0.8);
      border: 1px solid #2c3e50;
      border-radius: 4px;
      padding: 10px;
      display: flex;
      flex-direction: column;
      box-shadow: inset 0 0 10px rgba(0, 234, 255, 0.1);

      h3 { margin: 0 0 10px 0; font-size: 16px; border-left: 4px solid #00eaff; padding-left: 10px; }

      .chart-box {
        flex: 1;
        position: relative;
        min-height: 0; /* 允许 flex 子项收缩 */
      }
    }

    /* 高度分配 */
    .left-col .panel, .right-col .panel { height: 33.33%; }

    .center-col {
      .map-panel { height: 60%; position: relative; }
      .panel:last-child { height: 40%; }

      .map-container { position: relative; width: 100%; height: 100%; }
      .ranking-list {
        position: absolute;
        top: 10px;
        left: 10px;
        background: rgba(0,0,0,0.5);
        padding: 10px;
        border-radius: 4px;
        width: 150px;
        h4 { margin: 0 0 10px 0; color: #ffeb3b; }
        ul { list-style: none; padding: 0; margin: 0; }
        li { display: flex; justify-content: space-between; margin-bottom: 5px; font-size: 12px; }
        .rank-num { display: inline-block; width: 16px; height: 16px; border-radius: 50%; background: #555; text-align: center; line-height: 16px; margin-right: 5px; }
        .rank-num.top3 { background: #ffeb3b; color: #000; }
        .val { color: #00eaff; }
      }
    }
  }
}
</style>