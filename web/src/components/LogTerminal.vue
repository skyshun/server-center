<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { NAlert, NButton, NRadioButton, NRadioGroup, NSpace, NTag } from 'naive-ui';
import { Terminal } from '@xterm/xterm';
import { FitAddon } from '@xterm/addon-fit';
import { useAuthStore } from '@/stores/auth';

const props = defineProps<{
  nodeId: string;
  driver: string;
  program: string;
  initialStream?: 'stdout' | 'stderr';
}>();

const authStore = useAuthStore();
const containerRef = ref<HTMLElement | null>(null);
const streamType = ref<'stdout' | 'stderr'>(props.initialStream || 'stdout');
const connectionState = ref<'connecting' | 'streaming' | 'closed' | 'error'>('connecting');
const paused = ref(false);
const droppedLinesTotal = ref(0);
const rotatedCount = ref(0);

let term: Terminal | null = null;
let fitAddon: FitAddon | null = null;
let resizeObserver: ResizeObserver | null = null;
let es: EventSource | null = null;

// 16ms requestAnimationFrame coalescing buffer to maintain 60fps under log bursts.
let pendingChunks: string[] = [];
let rafId: number | null = null;

function flushTerminalBuffer() {
  rafId = null;
  if (!term || pendingChunks.length === 0) return;
  const payload = pendingChunks.join('');
  pendingChunks = [];
  term.write(payload);
}

function enqueueWrite(text: string) {
  pendingChunks.push(text);
  if (rafId === null) {
    rafId = window.requestAnimationFrame(flushTerminalBuffer);
  }
}

function closeStream() {
  if (es) {
    es.close();
    es = null;
  }
}

function connectStream() {
  closeStream();
  droppedLinesTotal.value = 0;
  rotatedCount.value = 0;
  connectionState.value = 'connecting';

  const qs = new URLSearchParams({
    node_id: props.nodeId,
    driver: props.driver || 'supervisor',
    program: props.program,
    stream_type: streamType.value,
    tail_lines: '200',
    token: authStore.token,
  });

  const source = new EventSource(`/api/v1/stream/logs?${qs.toString()}`);
  es = source;

  source.addEventListener('log.connected', () => {
    connectionState.value = 'streaming';
    enqueueWrite(
      `\x1b[36m[server-center] attached ${props.program} (${streamType.value})\x1b[0m\r\n`
    );
  });

  source.addEventListener('log.batch', (ev) => {
    connectionState.value = 'streaming';
    try {
      const batch = JSON.parse((ev as MessageEvent).data) as {
        lines?: string[];
        dropped_lines?: number;
        rotated?: boolean;
        eof?: boolean;
      };
      if (batch.dropped_lines && batch.dropped_lines > 0) {
        droppedLinesTotal.value += batch.dropped_lines;
      }
      if (batch.rotated) {
        rotatedCount.value += 1;
        enqueueWrite(
          '\x1b[33m[server-center] logrotate detected — seamlessly switched to new log file\x1b[0m\r\n'
        );
      }
      if (!paused.value && Array.isArray(batch.lines) && batch.lines.length > 0) {
        enqueueWrite(batch.lines.join('\r\n') + '\r\n');
      }
      if (batch.eof) {
        connectionState.value = 'closed';
        enqueueWrite(
          '\x1b[31m[server-center] stream reached EOF (agent disconnected or idle TTL)\x1b[0m\r\n'
        );
        closeStream();
      }
    } catch {
      // Ignore malformed SSE frames.
    }
  });

  source.addEventListener('log.eof', () => {
    connectionState.value = 'closed';
    closeStream();
  });

  source.onerror = () => {
    if (es !== source) return;
    connectionState.value = 'error';
    closeStream();
  };
}

function clearTerminal() {
  term?.clear();
  droppedLinesTotal.value = 0;
  rotatedCount.value = 0;
}

onMounted(() => {
  term = new Terminal({
    scrollback: 5000,
    convertEol: false,
    disableStdin: true,
    cursorBlink: false,
    fontFamily: "'JetBrains Mono', 'Cascadia Code', Consolas, monospace",
    fontSize: 12.5,
    lineHeight: 1.35,
    theme: {
      background: '#090d16',
      foreground: '#e2e8f0',
      cursor: '#38bdf8',
      selectionBackground: 'rgba(56, 189, 248, 0.32)',
    },
  });
  fitAddon = new FitAddon();
  term.loadAddon(fitAddon);

  if (containerRef.value) {
    term.open(containerRef.value);
    fitAddon.fit();
    resizeObserver = new ResizeObserver(() => {
      fitAddon?.fit();
    });
    resizeObserver.observe(containerRef.value);
  }

  connectStream();
});

watch(
  () => [props.nodeId, props.driver, props.program, streamType.value],
  () => {
    term?.clear();
    connectStream();
  }
);

onBeforeUnmount(() => {
  closeStream();
  if (rafId !== null) {
    window.cancelAnimationFrame(rafId);
    rafId = null;
  }
  resizeObserver?.disconnect();
  term?.dispose();
});
</script>

<template>
  <div class="log-terminal-wrap">
    <div class="log-toolbar">
      <NSpace align="center" :size="10">
        <NRadioGroup v-model:value="streamType" size="small">
          <NRadioButton value="stdout">STDOUT</NRadioButton>
          <NRadioButton value="stderr">STDERR</NRadioButton>
        </NRadioGroup>

        <NTag
          size="small"
          :type="
            connectionState === 'streaming'
              ? 'success'
              : connectionState === 'connecting'
                ? 'warning'
                : 'error'
          "
        >
          {{
            connectionState === 'streaming'
              ? '实时推流中'
              : connectionState === 'connecting'
                ? '连接中...'
                : connectionState === 'closed'
                  ? '流已结束'
                  : '连接中断'
          }}
        </NTag>

        <NTag v-if="rotatedCount > 0" size="small" type="info">
          logrotate 跟随 {{ rotatedCount }} 次
        </NTag>
      </NSpace>

      <NSpace :size="8">
        <NButton size="small" secondary @click="paused = !paused">
          {{ paused ? '恢复输出' : '暂停滚屏' }}
        </NButton>
        <NButton size="small" secondary @click="clearTerminal">清屏</NButton>
        <NButton size="small" type="primary" ghost @click="connectStream">重连</NButton>
      </NSpace>
    </div>

    <NAlert
      v-if="droppedLinesTotal > 0"
      type="warning"
      :show-icon="true"
      class="backpressure-banner"
    >
      触发日志背压保护：Agent 环形队列已自动丢弃较旧的
      <strong class="tabular-nums">{{ droppedLinesTotal.toLocaleString() }}</strong>
      行高吞吐日志，当前保留最新实时现场。
    </NAlert>

    <div ref="containerRef" class="xterm-stage" />
  </div>
</template>

<style scoped>
.log-terminal-wrap {
  display: flex;
  flex-direction: column;
  height: 100%;
  gap: 10px;
}

.log-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
}

.backpressure-banner {
  flex-shrink: 0;
}

.xterm-stage {
  flex: 1;
  min-height: 460px;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid #1f2937;
  background: #090d16;
  padding: 6px 8px;
}
</style>
