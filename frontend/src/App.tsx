
import { Routes, Route } from 'react-router-dom'
import Sender from './pages/Sender'
import Receiver from './pages/Receiver'

function App() {
  return (
    <>
      <Routes>
        <Route path='/' element={<Sender/>} />
        <Route path='/receive/:roomId' element={<Receiver/>} />
      </Routes>
    </>
  )
}

export default App
