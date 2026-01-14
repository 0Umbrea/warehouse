<template>
  <el-card class="box-card">
    <template #header>
      <div class="card-header">
        <span>🌍 实时省份交易 (每5分钟聚合)</span>
        <el-tag type="success" v-if="lastUpdate">数据时间: {{ lastUpdate }}</el-tag>
      </div>
    </template>
    <el-table :data="tableData" style="width: 100%" stripe height="400">
      <el-table-column prop="provinceName" label="省份" width="100" />
      <el-table-column prop="orderCount" label="订单量" width="100" />
      <el-table-column prop="totalAmount" label="GMV (总金额)">
        <template #default="scope">
          <span style="color: #f56c6c; font-weight: bold">¥ {{ scope.row.totalAmount }}</span>
        </template>
      </el-table-column>
    </el-table>
  </el-card>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import axios from 'axios'

const tableData = ref([])
const lastUpdate = ref('')
let timer = null

const fetchData = async () => {
  try {
    // 访问刚才写的 FastAPI 接口
    const res = await axios.get('http://localhost:8000/api/stats')
    tableData.value = res.data
    if (res.data.length > 0) {
      lastUpdate.value = res.data[0].ts_str
    }
  } catch (err) {
    console.error("请求失败", err)
  }
}

onMounted(() => {
  fetchData()
  timer = setInterval(fetchData, 3000) // 3秒刷新一次
})

onUnmounted(() => {
  clearInterval(timer)
})
</script>

<style scoped>
.card-header { display: flex; justify-content: space-between; align-items: center; }
</style>