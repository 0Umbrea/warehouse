<template>
  <el-card class="box-card">
    <template #header>
      <div class="card-header">
        <span style="color: red; font-weight: bold;">🚨 恶意刷单黑名单</span>
        <el-tag type="danger">{{ list.length }} 人</el-tag>
      </div>
    </template>
    <el-table :data="list" style="width: 100%" height="400">
      <el-table-column type="index" width="50" />
      <el-table-column prop="userId" label="违规用户ID">
        <template #default="scope">
          <el-tag effect="dark" type="danger">{{ scope.row.userId }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="riskLevel" label="风险等级" />
    </el-table>
  </el-card>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import axios from 'axios'

const list = ref([])
let timer = null

const fetchData = async () => {
  try {
    const res = await axios.get('http://localhost:8000/api/blacklist')
    list.value = res.data
  } catch (err) {
    console.error(err)
  }
}

onMounted(() => {
  fetchData()
  timer = setInterval(fetchData, 3000)
})

onUnmounted(() => clearInterval(timer))
</script>