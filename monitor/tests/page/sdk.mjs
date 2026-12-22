// A stand-in for @hermes/plugin-sdk: plain elements with the props the page uses, the app's real query
// library, and a `host` that records what the page asks of it.
import { createElement as h } from 'react'

export { useQuery } from '@tanstack/react-query'
export const ROUTES_AREA = 'routes'
export const SIDEBAR_NAV_AREA = 'sidebar-nav'

export const calls = []
const note = name => (...args) => void calls.push([name, ...args])
export const host = { notify: note('notify'), notifyError: note('notifyError'), navigate: note('navigate'), openSession: note('openSession') }

export const Badge = ({ variant, size, ...props }) => h('span', { 'data-variant': variant, ...props })
export const Button = ({ variant, size, ...props }) => h('button', { type: 'button', ...props })
export const Checkbox = ({ checked, onCheckedChange, ...props }) => h('input', { type: 'checkbox', checked, onChange: ev => onCheckedChange(ev.target.checked), ...props })
export const EmptyState = ({ title, description }) => h('div', { 'data-empty': '' }, title, ' ', description)
export const ErrorState = ({ title, description }) => h('div', { role: 'alert' }, title, ' ', description)
export const StatusDot = ({ tone }) => h('i', { 'data-tone': tone })
export const SearchField = ({ value, onChange, ...props }) => h('input', { value, onChange: ev => onChange(ev.target.value), 'aria-label': props['aria-label'] })
export const SegmentedControl = ({ options, value, onChange }) =>
  h('div', { role: 'group' }, options.map(o => h('button', { key: o.id, type: 'button', 'aria-pressed': o.id === value, 'data-option': o.id, onClick: () => onChange(o.id) }, o.label)))
export const Select = ({ children }) => h('div', null, children)
export const SelectTrigger = ({ children, ...props }) => h('button', { type: 'button', ...props }, children)
export const SelectValue = () => null
export const SelectContent = () => null
export const SelectItem = () => null
