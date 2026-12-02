<script setup lang="ts">
import { computed, ref } from 'vue';
import { NButton, NEmpty, NSpace, NTabPane, NTabs, NTag, useMessage } from 'naive-ui';

interface Props {
  diffText?: string;
  beforeJson?: string;
  afterJson?: string;
}

const props = withDefaults(defineProps<Props>(), {
  diffText: '',
  beforeJson: '',
  afterJson: '',
});

const message = useMessage();
const activeTab = ref<'diff' | 'snapshots'>('diff');

interface ParsedDiffLine {
  kind: 'meta' | 'hunk' | 'add' | 'del' | 'ctx';
  oldNum: string;
  newNum: string;
  sign: string;
  text: string;
}

const parsedLines = computed<ParsedDiffLine[]>(() => {
  const raw = (props.diffText || '').replace(/\r\n/g, '\n');
  if (!raw.trim()) return [];

  const lines = raw.split('\n');
  if (lines[lines.length - 1] === '') lines.pop();

  let oldLine = 0;
  let newLine = 0;
  const result: ParsedDiffLine[] = [];

  for (const line of lines) {
    if (line.startsWith('--- ') || line.startsWith('+++ ')) {
      result.push({ kind: 'meta', oldNum: '', newNum: '', sign: '', text: line });
      continue;
    }
    if (line.startsWith('@@')) {
      const m = /@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@/.exec(line);
      if (m) {
        oldLine = Number(m[1]);
        newLine = Number(m[2]);
      }
      result.push({ kind: 'hunk', oldNum: '···', newNum: '···', sign: '', text: line });
      continue;
    }
    if (line.startsWith('+')) {
      result.push({
        kind: 'add',
        oldNum: '',
        newNum: newLine > 0 ? String(newLine++) : '',
        sign: '+',
        text: line.slice(1),
      });
      continue;
    }
    if (line.startsWith('-')) {
      result.push({
        kind: 'del',
        oldNum: oldLine > 0 ? String(oldLine++) : '',
        newNum: '',
        sign: '-',
        text: line.slice(1),
      });
      continue;
    }
    const content = line.startsWith(' ') ? line.slice(1) : line;
    result.push({
      kind: 'ctx',
      oldNum: oldLine > 0 ? String(oldLine++) : '',
      newNum: newLine > 0 ? String(newLine++) : '',
      sign: ' ',
      text: content,
    });
  }
  return result;
});

const stats = computed(() => {
  let additions = 0;
  let deletions = 0;
  for (const l of parsedLines.value) {
    if (l.kind === 'add') additions++;
    else if (l.kind === 'del') deletions++;
  }
  return { additions, deletions };
});

async function copyDiff() {
  try {
    await navigator.clipboard.writeText(props.diffText || '');
    message.success('Unified Diff 已复制到剪贴板');
  } catch {
    message.warning('复制失败，请手动选中复制');
  }
}
</script>

<template>
  <div class="diff-viewer">
    <div class="diff-toolbar">
      <NSpace align="center" :size="8">
        <NTag size="small" type="success" :bordered="false" class="tabular-nums"
          >+{{ stats.additions }}</NTag
        >
        <NTag size="small" type="error" :bordered="false" class="tabular-nums"
          >-{{ stats.deletions }}</NTag
        >
      </NSpace>
      <NButton v-if="diffText" size="tiny" secondary @click="copyDiff">复制 Unified Diff</NButton>
    </div>

    <NTabs v-model:value="activeTab" type="line" size="small">
      <NTabPane name="diff" tab="Unified Diff 高亮">
        <div v-if="parsedLines.length > 0" class="diff-code-box mono">
          <div
            v-for="(row, idx) in parsedLines"
            :key="idx"
            class="diff-line"
            :class="`diff-${row.kind}`"
          >
            <span class="diff-num tabular-nums">{{ row.oldNum }}</span>
            <span class="diff-num tabular-nums">{{ row.newNum }}</span>
            <span class="diff-sign">{{ row.sign }}</span>
            <span class="diff-content">{{ row.text }}</span>
          </div>
        </div>
        <NEmpty v-else description="本次操作无文本变更差异" style="padding: 28px 0" />
      </NTabPane>

      <NTabPane name="snapshots" tab="脱敏前后快照 (JSON)">
        <div class="snapshot-grid">
          <div class="snapshot-pane">
            <div class="snapshot-label">变更前 (Before)</div>
            <pre class="snapshot-pre mono">{{ beforeJson || '（空）' }}</pre>
          </div>
          <div class="snapshot-pane">
            <div class="snapshot-label">变更后 (After)</div>
            <pre class="snapshot-pre mono">{{ afterJson || '（空）' }}</pre>
          </div>
        </div>
      </NTabPane>
    </NTabs>
  </div>
</template>

<style scoped>
.diff-viewer {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.diff-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.diff-code-box {
  background: #090e1a;
  border: 1px solid #1f2937;
  border-radius: 8px;
  overflow: auto;
  max-height: 520px;
  font-size: 12.5px;
  line-height: 1.55;
}

.diff-line {
  display: grid;
  grid-template-columns: 44px 44px 20px 1fr;
  padding: 0 10px 0 4px;
  white-space: pre;
  min-width: max-content;
}

.diff-num {
  color: #475569;
  text-align: right;
  padding-right: 8px;
  user-select: none;
  border-right: 1px solid rgba(51, 65, 85, 0.35);
}

.diff-sign {
  text-align: center;
  user-select: none;
  font-weight: 600;
}

.diff-content {
  padding-left: 4px;
}

.diff-meta {
  background: rgba(30, 41, 59, 0.75);
  color: #94a3b8;
  font-weight: 600;
}

.diff-hunk {
  background: rgba(56, 189, 248, 0.12);
  color: #7dd3fc;
}

.diff-add {
  background: rgba(16, 185, 129, 0.14);
  color: #6ee7b7;
}

.diff-add .diff-sign {
  color: #34d399;
}

.diff-del {
  background: rgba(244, 63, 94, 0.14);
  color: #fda4af;
}

.diff-del .diff-sign {
  color: #fb7185;
}

.diff-ctx {
  color: #cbd5e1;
}

.snapshot-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
  gap: 12px;
}

.snapshot-pane {
  border: 1px solid #1f2937;
  border-radius: 8px;
  background: #090e1a;
  overflow: hidden;
}

.snapshot-label {
  padding: 8px 12px;
  font-size: 12px;
  font-weight: 600;
  color: #94a3b8;
  background: #111827;
  border-bottom: 1px solid #1f2937;
}

.snapshot-pre {
  margin: 0;
  padding: 12px;
  font-size: 12px;
  line-height: 1.5;
  color: #e2e8f0;
  max-height: 460px;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-all;
}
</style>
