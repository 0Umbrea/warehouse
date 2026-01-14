<template>
  <div class="table-container">
    <el-row :gutter="20">
      <el-col :span="16">
        <el-card>
          <template #header><span>🌍 实时省份交易 (每5分钟)</span></template>
          <el-table :data="stats" stripe height="400">
            <el-table-column prop="provinceName" label="省份" />
            <el-table-column prop="orderCount" label="订单量" />
            <el-table-column prop="totalAmount" label="GMV">
              <template #default="scope">¥ {{ scope.row.totalAmount }}</template>
            </el-table-column>
            <el-table-column prop="ts_str" label="更新时间" />
          </el-table>
        </el-card>
      </el-col>
      <el-col :span="8">
        <el-card>
          <template #header><span style="color:red">🚨 黑名单监控</span></template>
          <el-table :data="blacklist" height="400">
            <el-table-column type="index" width="50" />
            <el-table-column prop="userId" label="违规用户ID">
              <template #default="scope"><el-tag type="danger">{{ scope.row.userId }}</el-tag></template>
            </el-table-column>
          </el-table>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import axios from 'axios'

const stats = ref([])
const blacklist = ref([])
let timer = null

const fetchData = async () => {
  try {
    const res1 = await axios.get('http://localhost:8000/api/stats')
    stats.value = res1.data
    const res2 = await axios.get('http://localhost:8000/api/blacklist')
    blacklist.value = res2.data
  } catch (e) { console.error(e) }
}

onMounted(() => {
  fetchData()
  timer = setInterval(fetchData, 3000)
})
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.table-container { padding: 20px; background: #f0f2f5; height: 100vh; }
</style>