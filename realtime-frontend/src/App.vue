<template>
  <div id="app">
    <!-- 悬浮切换按钮 -->
    <div class="switch-btn" @click="toggleView">
      {{ isDashboard ? '切换至表格视图' : '切换至大屏视图' }}
    </div>

    <!-- 视图容器 -->
    <component :is="isDashboard ? DashboardView : TableView" />
  </div>
</template>

<script setup>
import { ref } from 'vue'
import DashboardView from './components/DashboardView.vue'
import TableView from './components/TableView.vue'

const isDashboard = ref(true) // 默认显示大屏

const toggleView = () => {
  isDashboard.value = !isDashboard.value
}
</script>

<style>
/* 全局样式重置 */
body { margin: 0; padding: 0; overflow: hidden; }

/* 悬浮按钮样式 */
.switch-btn {
  position: fixed;
  top: 20px;
  left: 5%;
  transform: translateX(-50%);
  z-index: 9999;
  background: rgba(0, 234, 255, 0.2);
  border: 1px solid #00eaff;
  color: #00eaff;
  padding: 8px 20px;
  border-radius: 20px;
  cursor: pointer;
  font-weight: bold;
  backdrop-filter: blur(5px);
  transition: all 0.3s;
}

.switch-btn:hover {
  background: #00eaff;
  color: #000;
  box-shadow: 0 0 15px #00eaff;
}
</style>