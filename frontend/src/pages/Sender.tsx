
import { useEffect, useRef, useState } from 'react'

const API_URL = 'http://localhost:8000'
const WS_URL = 'ws://localhost:8000/ws'
const CHUNK_SIZE = 64 * 1024
const MAX_BUFFER_SIZE = 1024 * 1024

type FileInfo = {
  name: string
  size: number
  mimeType: string
}

function Sender() {
  const [files, setFiles] = useState<File[]>([])
  const [shareLink, setShareLink] = useState('')
  const [status, setStatus] = useState('Select files to get started')
  const [progress, setProgress] = useState(0)
  const [isSharing, setIsSharing] = useState(false)

  const wsRef = useRef<WebSocket | null>(null)
  const pcRef = useRef<RTCPeerConnection | null>(null)
  const channelRef = useRef<RTCDataChannel | null>(null)
  const filesRef = useRef<File[]>([])
  const transferStartedRef = useRef(false)

  useEffect(() => {
    return () => {
      channelRef.current?.close()
      pcRef.current?.close()
      wsRef.current?.close()
    }
  }, [])

  const sendSignal = (message: object) => {
    const ws = wsRef.current

    if (ws?.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(message))
    }
  }

  const waitForBuffer = (channel: RTCDataChannel) => {
    return new Promise<void>((resolve, reject) => {
      if (channel.readyState !== 'open') {
        reject(new Error('Connection lost during transfer'))
        return
      }

      if (channel.bufferedAmount <= MAX_BUFFER_SIZE) {
        resolve()
        return
      }

      const handleLow = () => {
        cleanup()
        resolve()
      }

      const handleClose = () => {
        cleanup()
        reject(new Error('Connection lost during transfer'))
      }

      const cleanup = () => {
        channel.removeEventListener('bufferedamountlow', handleLow)
        channel.removeEventListener('close', handleClose)
      }

      channel.addEventListener('bufferedamountlow', handleLow, {
        once: true,
      })

      channel.addEventListener('close', handleClose, {
        once: true,
      })
    })
  }

  const transferFiles = async (channel: RTCDataChannel) => {
    const selectedFiles = filesRef.current

    if (!selectedFiles.length || transferStartedRef.current) return

    transferStartedRef.current = true

    const totalSize = selectedFiles.reduce(
      (total, file) => total + file.size,
      0
    )

    let totalSent = 0
    let lastUpdate = 0

    setProgress(0)
    setStatus('Sending files...')

    try {
      channel.bufferedAmountLowThreshold = 256 * 1024

      for (let index = 0; index < selectedFiles.length; index++) {
        const file = selectedFiles[index]

        if (channel.readyState !== 'open') {
          throw new Error('Connection lost during transfer')
        }

        channel.send(JSON.stringify({
          type: 'file_start',
          index,
        }))

        let offset = 0

        while (offset < file.size) {
          await waitForBuffer(channel)

          if (channel.readyState !== 'open') {
            throw new Error('Connection lost during transfer')
          }

          const chunk = await file
            .slice(offset, offset + CHUNK_SIZE)
            .arrayBuffer()

          channel.send(chunk)

          offset += chunk.byteLength
          totalSent += chunk.byteLength

          const now = Date.now()

          if (now - lastUpdate > 200 || totalSent === totalSize) {
            setProgress(
              totalSize > 0
                ? Math.round((totalSent / totalSize) * 100)
                : 100
            )

            lastUpdate = now
          }
        }

        channel.send(JSON.stringify({
          type: 'file_complete',
          index,
        }))
      }

      channel.send(JSON.stringify({
        type: 'transfer_complete',
      }))

      setProgress(100)
      setStatus('All files sent successfully')
    } catch (error) {
      transferStartedRef.current = false

      setStatus(
        error instanceof Error ? error.message : 'Transfer failed'
      )
    }
  }

  const createShare = async () => {
    if (!files.length) return

    filesRef.current = files
    transferStartedRef.current = false

    setIsSharing(true)
    setShareLink('')
    setStatus('Preparing connection...')
    setProgress(0)

    try {
      const response = await fetch(`${API_URL}/api/turn-credentials`)

      if (!response.ok) {
        throw new Error('Could not obtain TURN credentials')
      }

      const { iceServers } = await response.json()

      const ws = new WebSocket(WS_URL)
      wsRef.current = ws

      ws.onopen = () => {
        ws.send(JSON.stringify({ type: 'create_room' }))
      }

      ws.onmessage = async (event) => {
        const message = JSON.parse(event.data)

        if (message.type === 'room_created') {
          const link = `${window.location.origin}/receive/${message.room_id}`

          setShareLink(link)
          setStatus('Waiting for receiver...')
        }

        if (message.type === 'peer_joined') {
          setStatus('Receiver connected. Establishing connection...')

          const pc = new RTCPeerConnection({ iceServers })
          pcRef.current = pc

          pc.onicecandidate = (event) => {
            if (event.candidate) {
              sendSignal({
                type: 'ice_candidate',
                candidate: event.candidate,
              })
            }
          }

          pc.onconnectionstatechange = () => {
            if (pc.connectionState === 'failed') {
              setStatus('Connection failed. Please try again.')
            }
          }

          const channel = pc.createDataChannel('file-transfer')
          channelRef.current = channel

          channel.onopen = () => {
            setStatus('Connected. Waiting for receiver to accept...')

            const manifest: FileInfo[] = filesRef.current.map((file) => ({
              name: file.name,
              size: file.size,
              mimeType: file.type || 'application/octet-stream',
            }))

            channel.send(JSON.stringify({
              type: 'file_manifest',
              files: manifest,
            }))
          }

          channel.onmessage = (event) => {
            if (typeof event.data !== 'string') return

            const data = JSON.parse(event.data)

            if (data.type === 'accepted') {
              transferFiles(channel)
            }

            if (data.type === 'rejected') {
              setStatus('Receiver declined the transfer')
            }
          }

          const offer = await pc.createOffer()
          await pc.setLocalDescription(offer)

          sendSignal({
            type: 'offer',
            sdp: pc.localDescription,
          })
        }

        if (message.type === 'answer') {
          const pc = pcRef.current

          if (pc) {
            await pc.setRemoteDescription(message.sdp)
          }
        }

        if (message.type === 'ice_candidate') {
          const pc = pcRef.current

          if (pc && message.candidate) {
            try {
              await pc.addIceCandidate(message.candidate)
            } catch (error) {
              console.error('ICE candidate error:', error)
            }
          }
        }

        if (message.type === 'peer_disconnected') {
          setStatus('Receiver disconnected')
        }

        if (message.type === 'room_closed') {
          setStatus('Sharing room closed')
        }

        if (message.type === 'error') {
          setStatus(message.message)
        }
      }

      ws.onerror = () => {
        setStatus('WebSocket connection failed')
      }

      ws.onclose = () => {
        if (!transferStartedRef.current) {
          setStatus('Sharing connection closed')
        }
      }
    } catch (error) {
      setIsSharing(false)

      setStatus(
        error instanceof Error ? error.message : 'Something went wrong'
      )
    }
  }

  const copyLink = async () => {
    await navigator.clipboard.writeText(shareLink)
    setStatus('Sharing link copied')
  }

  const cancelSharing = () => {
    channelRef.current?.close()
    pcRef.current?.close()
    wsRef.current?.close()

    channelRef.current = null
    pcRef.current = null
    wsRef.current = null

    setShareLink('')
    setProgress(0)
    setIsSharing(false)
    transferStartedRef.current = false
    setStatus('Sharing cancelled')
  }

  const totalSize = files.reduce((total, file) => total + file.size, 0)

  return (
    <main className="min-h-screen flex items-center justify-center p-6">
      <div className="w-full max-w-lg space-y-6">
        <h1 className="text-2xl font-semibold">Send files</h1>

        <p className="text-gray-500">
          Share files directly between devices without uploading them
          to cloud storage.
        </p>

        <input
          type="file"
          multiple
          disabled={isSharing}
          onChange={(event) => {
            setFiles(Array.from(event.target.files || []))
          }}
          className="block w-full"
        />

        {files.length > 0 && (
          <div className="rounded border p-4 space-y-3">
            <div className="flex justify-between">
              <p className="font-medium">
                {files.length} {files.length === 1 ? 'file' : 'files'} selected
              </p>

              <p className="text-sm text-gray-500">
                {(totalSize / (1024 * 1024)).toFixed(2)} MB total
              </p>
            </div>

            <div className="max-h-60 overflow-y-auto space-y-3">
              {files.map((file, index) => (
                <div
                  key={`${file.name}-${file.lastModified}-${index}`}
                  className="border-b pb-2 last:border-0"
                >
                  <p className="font-medium break-all">{file.name}</p>
                  <p className="text-sm text-gray-500">
                    {(file.size / (1024 * 1024)).toFixed(2)} MB
                  </p>
                </div>
              ))}
            </div>
          </div>
        )}

        {!isSharing && (
          <button
            onClick={createShare}
            disabled={!files.length}
            className="w-full rounded bg-black text-white p-3 disabled:opacity-40"
          >
            Create sharing link
          </button>
        )}

        {shareLink && (
          <div className="space-y-3">
            <p className="font-medium">
              Share this link with the receiver
            </p>

            <div className="flex gap-2">
              <input
                readOnly
                value={shareLink}
                className="min-w-0 flex-1 rounded border p-3"
              />

              <button
                onClick={copyLink}
                className="rounded border px-4"
              >
                Copy
              </button>
            </div>
          </div>
        )}

        <div className="space-y-2">
          <p className="text-sm text-gray-600">{status}</p>

          {progress > 0 && (
            <>
              <div className="h-2 w-full overflow-hidden rounded bg-gray-200">
                <div
                  className="h-full bg-black transition-all"
                  style={{ width: `${progress}%` }}
                />
              </div>

              <p className="text-sm">{progress}% sent</p>
            </>
          )}
        </div>

        {isSharing && (
          <button
            onClick={cancelSharing}
            className="rounded border px-4 py-2"
          >
            Cancel sharing
          </button>
        )}
      </div>
    </main>
  )
}

export default Sender
