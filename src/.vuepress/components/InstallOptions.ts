/*
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
 */

import { cloneVNode, defineComponent, h, nextTick, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'

const linuxMethods = { ubuntu: 'apt', alma: 'rpm', other: 'sdk' }
type Group = 'cpp' | 'cli'

export default defineComponent({
  setup(_, { slots }) {
    const route = useRoute()
    const router = useRouter()
    const methods = reactive({ cpp: 'apt', cli: 'apt' })
    const linux = reactive({ cpp: 'ubuntu', cli: 'ubuntu' })
    const initial = ref('java')
    const revision = ref(0)
    const anchor = ref('cpp-packages')
    const root = ref<HTMLElement>()
    let current = 'java'

    // Only change the URL for user selections. Preserve legacy links on initial load.
    function select(tab: string) {
      if (current === tab) return
      current = tab
      const method = tab === 'cpp' || tab === 'cli' ? methods[tab] : ''
      share('#' + tab + (method ? '-' + method : ''))
    }

    function share(hash: string) {
      if (hash !== route.hash) void router.replace({ path: route.path, query: route.query, hash })
    }

    // Both native tabs use the same Markdown with separate selections.
    const packages = ({ group }: { group: Group }) => {
      const choose = (name: string) => share('#' + group + (name ? '-' + name : ''))
      return slots.native!({
        group, method: methods[group], linux: linux[group],
        selectLinux: (distro: keyof typeof linuxMethods) => choose(linuxMethods[distro]),
        option: (name: string) => ({
          type: 'button',
          'aria-expanded': methods[group] === name,
          'aria-controls': group + '-' + name,
          onClick: () => choose(methods[group] === name ? '' : name),
        }),
      })
    }

    async function open(hash: string) {
      const [tab, section = '', extra] = hash.slice(1).split('-')
      if (extra !== undefined) return
      if (tab === 'cpp' || tab === 'cli') {
        const overview = section === 'packages' || section === 'checksums'
        const method = overview ? 'apt' : section
        if (!['', 'apt', 'ubuntu', 'rpm', 'sdk', 'macos', 'homebrew', 'windows'].includes(method)) return
        anchor.value = overview ? hash.slice(1) : tab + '-packages'
        methods[tab] = method
        if (method === 'rpm') linux[tab] = 'alma'
        if (method === 'sdk') linux[tab] = 'other'
        if (method === 'apt' || method === 'ubuntu') linux[tab] = 'ubuntu'
      } else if (section || !['java', 'python', 'go'].includes(tab)) return
      if (current !== tab) {
        current = tab
        initial.value = tab
        // The copy plugin runs only on page loads. Preserve its localized controls on remount.
        const buttons = root.value?.querySelectorAll('.vp-copy-code-button')
        revision.value++
        await nextTick()
        if (buttons?.length) root.value?.querySelectorAll('pre').forEach((pre, index) => {
          if (buttons[index]) {
            pre.before(buttons[index])
            pre.setAttribute('copy-code', '')
          }
        })
        requestAnimationFrame(() => document.getElementById(hash.slice(1))?.scrollIntoView())
      }
    }

    onMounted(() => {
      const from = route.redirectedFrom
      if (!route.hash && from?.path === route.path && from.hash)
        void router.replace({ path: route.path, query: from.query, hash: from.hash })
      else open(route.hash)
    })
    watch(() => route.hash, open)

    return () => {
      const [tabs] = slots.default!({ packages, select, openCpp: () => share('#cpp-apt') })
      // Theme Hope reads the active index only when mounting the tab group.
      const choices: { id: string }[] = tabs.props!.data
      const active = choices.findIndex(({ id }) => id === initial.value)
      return h('div', { ref: root, class: 'download-tabs', id: anchor.value }, [
        cloneVNode(tabs, { active, key: revision.value }),
      ])
    }
  },
})
