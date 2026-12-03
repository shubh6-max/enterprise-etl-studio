import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import './styles/theme.css'
import App from './app/App.tsx'

const root = document.getElementById('root')
if (!root) throw new Error('index.html is missing the #root element.')

createRoot(root).render(
  <StrictMode>
    <App />
  </StrictMode>,
)
