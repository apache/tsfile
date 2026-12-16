<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
<script setup lang="ts">
import { nextTick, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'

const tabs = [
  { id: 'java', title: 'Java' },
  { id: 'python', title: 'Python' },
  { id: 'cpp', title: 'C/C++' },
  { id: 'go', title: 'Go' },
  { id: 'cli', title: 'CLI' },
] as const
type Tab = typeof tabs[number]['id']
type PackageTab = 'cpp' | 'cli'

const route = useRoute()
const router = useRouter()
const container = ref<HTMLElement>()
const anchor = ref('cpp-packages')
const methods = ref({ cpp: 'apt', cli: 'apt' })
const linux = ref({ cpp: 'ubuntu', cli: 'ubuntu' })

function share(tab: Tab) {
  const method = tab === 'cpp' || tab === 'cli' ? methods.value[tab] : ''
  const hash = '#' + tab + (method ? '-' + method : '')
  if (hash !== route.hash) void router.replace({ path: route.path, query: route.query, hash })
}

function selectLinux(group: PackageTab, event: Event) {
  const distro = (event.target as HTMLSelectElement).value
  linux.value[group] = distro
  methods.value[group] = distro === 'ubuntu' ? 'apt' : distro === 'alma' ? 'rpm' : 'sdk'
  share(group)
}

function optionFor(group: PackageTab) {
  return (name: string) => {
    const panelId = group + '-' + name
    const expanded = methods.value[group] === name
    return {
      type: 'button',
      'aria-expanded': expanded,
      'aria-controls': panelId,
      onClick() {
        methods.value[group] = expanded ? '' : name
        share(group)
        if (expanded) return
        requestAnimationFrame(() => {
          const panel = document.getElementById(panelId)
          if (panel && panel.getBoundingClientRect().top > window.innerHeight - 150) {
            container.value?.scrollIntoView({ block: 'start' })
          }
        })
      },
    }
  }
}

const cppOption = optionFor('cpp')
const cliOption = optionFor('cli')

// Let VuePress handle tab focus and keyboard navigation. Read its selection after the event.
let restoring = false
async function onTabChange(event: Event) {
  if (restoring || !(event.target as Element).closest('[role="tab"]')) return
  await nextTick()
  const buttons = container.value?.querySelectorAll('[role="tab"]')
  if (!buttons) return
  const index = Array.from(buttons).findIndex(button => button.getAttribute('aria-selected') === 'true')
  if (index >= 0) share(tabs[index].id)
}

function openSection(hash: string, scroll = false) {
  const [tab, section, extra] = hash.slice(1).split('-')
  const index = tabs.findIndex(item => item.id === tab)
  if (index < 0 || extra !== undefined) return
  const overview = section === 'packages' || section === 'checksums'
  if (tab === 'cpp' || tab === 'cli') {
    const method = overview ? 'apt' : section || ''
    if (method === 'rpm') linux.value[tab] = 'alma'
    else if (method === 'sdk') linux.value[tab] = 'other'
    else if (method === 'apt' || method === 'ubuntu') linux.value[tab] = 'ubuntu'
    else if (!['', 'homebrew', 'macos', 'windows'].includes(method)) return
    methods.value[tab] = method
  } else if (section) return
  anchor.value = !section || overview ? hash.slice(1) : tab + '-packages'
  const button = container.value?.querySelectorAll<HTMLButtonElement>('[role="tab"]')[index]
  if (button && button.getAttribute('aria-selected') !== 'true') {
    restoring = true
    button.click()
    restoring = false
  }
  if (scroll) requestAnimationFrame(() => {
    document.getElementById(hash.slice(1))?.scrollIntoView({ block: 'start' })
  })
}

function openCpp() {
  openSection('#cpp-packages', true)
  share('cpp')
}

onMounted(() => {
  const original = route.redirectedFrom
  if (!route.hash && original?.path === route.path && original.hash) {
    openSection(original.hash, true)
    void router.replace({ path: route.path, query: original.query, hash: original.hash })
  } else {
    openSection(route.hash, true)
  }
})
watch(() => route.hash, hash => openSection(hash))
</script>

<template>
  <div ref="container" class="download-tabs" :id="anchor" @click="onTabChange" @keydown="onTabChange">
    <Tabs id="tsfile-download" :data="tabs">
      <template v-for="(tab, i) in tabs" #[`title${i}`]>{{ tab.title }}</template>
      <template #tab0><slot name="java" /></template>
      <template #tab1><slot name="python" /></template>
      <template #tab2>
        <slot
          name="native" group="cpp" :method="methods.cpp" :option="cppOption"
          :linux="linux.cpp" :selectLinux="selectLinux"
        />
      </template>
      <template #tab3><slot name="go" :openCpp="openCpp" /></template>
      <template #tab4>
        <slot
          name="native" group="cli" :method="methods.cli" :option="cliOption"
          :linux="linux.cli" :selectLinux="selectLinux"
        />
      </template>
    </Tabs>
  </div>
</template>

<style scoped>
.download-tabs,
.download-tabs :deep(.vp-tab > div[id]) {
  scroll-margin-top: calc(var(--navbar-height) + 1rem);
}

.download-tabs :deep(select) {
  font: inherit;
  color: var(--vp-c-accent);
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-border);
  border-radius: 4px;
  padding: 0.15rem;
  cursor: pointer;
}

.download-tabs :deep(table button) {
  padding: 0;
  border: 0;
  background: none;
  color: var(--vp-c-accent);
  font: inherit;
  font-weight: 500;
  cursor: pointer;
}

.download-tabs :deep(table button:hover),
.download-tabs :deep(table button[aria-expanded="true"]) {
  text-decoration: underline;
  text-underline-offset: 0.2em;
}

.download-tabs :deep(summary) {
  cursor: pointer;
}

.download-tabs :deep(details) {
  margin-block: 0.75rem;
}

@media (hover: none) {
  .download-tabs :deep(.vp-copy-code-button) {
    opacity: 1;
    right: 0;
  }

  .download-tabs :deep(div[class*="language-"]::before) {
    display: none;
  }

  .download-tabs :deep(pre) {
    margin-right: 2.5rem;
  }
}

@media (max-width: 540px) {
  .download-tabs :deep(table :is(th, td)) {
    padding: 0.5rem 0.27rem;
    font-size: 0.875rem;
  }

  .download-tabs :deep(table a) {
    white-space: nowrap;
  }
}

@media (max-width: 389px) {
  .download-tabs :deep(.vp-tab) {
    padding-inline: 0.25rem;
  }
}

@media (max-width: 374px) {
  .download-tabs :deep(table :is(th, td)) {
    padding-inline: 0.18rem;
    font-size: 0.8125rem;
  }

  .download-tabs {
    margin-inline: -1rem;
  }
}

@media (max-width: 419px) {
  .download-tabs :deep(.vp-tabs-nav) {
    display: flex;
  }

  .download-tabs :deep(.vp-tab-nav) {
    flex: 1;
    min-width: 0;
    padding-inline: 0.25rem;
  }

  .download-tabs :deep(.vp-tab-nav:last-child::after) {
    display: none;
  }
}
</style>
