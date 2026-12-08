
import { useEffect, useRef, useState } from 'react'
import { useParams } from 'react-router-dom'

const API_URL = 'http://localhost:8000'
const WS_URL = 'ws://localhost:8000/ws'

type FileInfo = {
  name: string
  size: number
  mimeType: string
}

type ReceivedFile = {
  name: string
  size: number
  blob: Blob
}

function Receiver() {
  const { roomId } = useParams()

  const [status, setStatus] = useState('Connecting to sender...')
  const [fileInfos, setFileInfos] = useState<FileInfo[]>([])
  const [progress, setProgress] = useState(0)
  const [completed, setCompleted] = useState(false)
  const [accepted, setAccepted] = useState(false)
  const [receivedFiles, setReceivedFiles] = useState<ReceivedFile[]>([])

  const wsRef = useRef<WebSocket | null>(null)
  const pcRef = useRef<RTCPeerConnection | null>(null)
  const channelRef = useRef<RTCDataChannel | null>(null)

  const chunksRef = useRef<ArrayBuffer[]>([])
  const currentFileRef = useRef<FileInfo | null>(null)
  const receivedBytesRef = useRef(0)
  const pendingCandidatesRef = useRef<RTCIceCandidateInit[]>([])
  const fileInfosRef = useRef<FileInfo[]>([])

  const totalSize = fileInfos.reduce(
    (total, file) => total + file.size,
    0
  )

  useEffect(() => {
    if (!roomId) return

    let cancelled = false

    const sendSignal = (message: object) => {
      const ws = wsRef.current

      if (ws?.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(message))
      }
    }

    const connect = async () => {
      try {
        const response = await fetch(`${API_URL}/api/turn-credentials`)

        if (!response.ok) {
          throw new Error('Could not obtain TURN credentials')
        }

        const { iceServers } = await response.json()

        if (cancelled) return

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
            setStatus('Connection failed')
          }
        }

        pc.ondatachannel = (event) => {
          const channel = event.channel

          channelRef.current = channel
          channel.binaryType = 'arraybuffer'

          channel.onopen = () => {
            setStatus('Connected. Waiting for file information...')
          }

          channel.onmessage = (event) => {
            if (typeof event.data === 'string') {
              const message = JSON.parse(event.data)

              if (message.type === 'file_manifest') {
                const infos: FileInfo[] = message.files

                fileInfosRef.current = infos
                setFileInfos(infos)
                setStatus('Sender wants to share files')
              }

              if (message.type === 'file_start') {
                const info = fileInfosRef.current[message.index]

                if (info) {
                  currentFileRef.current = info
                  chunksRef.current = []
                }
              }

              if (message.type === 'file_complete') {
                const info = currentFileRef.current

                if (info) {
                  const blob = new Blob(chunksRef.current, {
                    type: info.mimeType,
                  })

                  setReceivedFiles((previous) => [
                    ...previous,
                    {
                      name: info.name,
                      size: info.size,
                      blob,
                    },
                  ])

                  currentFileRef.current = null
                  chunksRef.current = []
                }
              }

              if (message.type === 'transfer_complete') {
                setCompleted(true)
                setProgress(100)
                setStatus('All files received successfully')
              }

              return
            }

            if (event.data instanceof ArrayBuffer) {
              chunksRef.current.push(event.data)
              receivedBytesRef.current += event.data.byteLength

              if (totalSize > 0) {
                setProgress(
                  Math.min(
                    100,
                    Math.round(
                      (receivedBytesRef.current / totalSize) * 100
                    )
                  )
                )
              }
            }
          }

          channel.onclose = () => {
            if (!completed) {
              setStatus('File transfer connection closed')
            }
          }
        }

        const ws = new WebSocket(WS_URL)
        wsRef.current = ws

        ws.onopen = () => {
          ws.send(JSON.stringify({
            type: 'join_room',
            room_id: roomId,
          }))
        }

        ws.onmessage = async (event) => {
          const message = JSON.parse(event.data)

          if (message.type === 'room_joined') {
            setStatus('Joined room. Waiting for sender...')
          }

          if (message.type === 'offer') {
            await pc.setRemoteDescription(message.sdp)

            for (const candidate of pendingCandidatesRef.current) {
              await pc.addIceCandidate(candidate)
            }

            pendingCandidatesRef.current = []

            const answer = await pc.createAnswer()
            await pc.setLocalDescription(answer)

            sendSignal({
              type: 'answer',
              sdp: pc.localDescription,
            })
          }

          if (message.type === 'ice_candidate') {
            if (message.candidate) {
              if (pc.remoteDescription) {
                try {
                  await pc.addIceCandidate(message.candidate)
                } catch (error) {
                  console.error('ICE candidate error:', error)
                }
              } else {
                pendingCandidatesRef.current.push(message.candidate)
              }
            }
          }

          if (message.type === 'room_closed') {
            setStatus('Sender has closed the sharing room')
          }

          if (message.type === 'peer_disconnected') {
            setStatus('Sender disconnected')
          }

          if (message.type === 'error') {
            setStatus(message.message)
          }
        }

        ws.onerror = () => {
          setStatus('WebSocket connection failed')
        }
      } catch (error) {
        setStatus(
          error instanceof Error ? error.message : 'Connection failed'
        )
      }
    }

    connect()

    return () => {
      cancelled = true
      channelRef.current?.close()
      pcRef.current?.close()
      wsRef.current?.close()
    }
  }, [roomId])

  const acceptFiles = () => {
    const channel = channelRef.current

    if (!channel || channel.readyState !== 'open') {
      setStatus('Connection is not ready')
      return
    }

    chunksRef.current = []
    receivedBytesRef.current = 0

    channel.send(JSON.stringify({ type: 'accepted' }))

    setAccepted(true)
    setStatus('Receiving files...')
  }

  const rejectFiles = () => {
    const channel = channelRef.current

    if (channel?.readyState === 'open') {
      channel.send(JSON.stringify({ type: 'rejected' }))
      channel.close()
    }

    setStatus('File transfer declined')
    setFileInfos([])
  }

  const downloadFile = (file: ReceivedFile) => {
    const url = URL.createObjectURL(file.blob)
    const anchor = document.createElement('a')

    anchor.href = url
    anchor.download = file.name
    document.body.appendChild(anchor)
    anchor.click()
    anchor.remove()

    setTimeout(() => URL.revokeObjectURL(url), 1000)
  }

  return (
    <main className="min-h-screen flex items-center justify-center p-6">
      <div className="w-full max-w-lg space-y-6">
        <h1 className="text-2xl font-semibold">Receive files</h1>

        <p className="text-sm text-gray-500">
          Room: {roomId}
        </p>

        {fileInfos.length > 0 && (
          <div className="rounded border p-4 space-y-3">
            <div className="flex justify-between gap-3">
              <p className="font-medium">
                {fileInfos.length} {fileInfos.length === 1 ? 'file' : 'files'}
              </p>

              <p className="text-sm text-gray-500">
                {(totalSize / (1024 * 1024)).toFixed(2)} MB total
              </p>
            </div>

            <div className="max-h-60 overflow-y-auto space-y-3">
              {fileInfos.map((file, index) => (
                <div
                  key={`${file.name}-${index}`}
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

        <p className="text-sm text-gray-600">{status}</p>

        {fileInfos.length > 0 && !accepted && !completed && (
          <div className="flex gap-3">
            <button
              onClick={acceptFiles}
              className="flex-1 rounded bg-black p-3 text-white"
            >
              Accept files
            </button>

            <button
              onClick={rejectFiles}
              className="flex-1 rounded border p-3"
            >
              Decline
            </button>
          </div>
        )}

        {accepted && (
          <div className="space-y-2">
            <div className="h-2 w-full overflow-hidden rounded bg-gray-200">
              <div
                className="h-full bg-black transition-all"
                style={{ width: `${progress}%` }}
              />
            </div>

            <p className="text-sm">{progress}% received</p>
            <p className="text-sm text-gray-500">
              {receivedFiles.length} of {fileInfos.length} files received
            </p>
          </div>
        )}

        {completed && (
          <div className="space-y-3">
            <p className="font-medium">Received files</p>

            {receivedFiles.map((file, index) => (
              <div
                key={`${file.name}-${index}`}
                className="flex items-center justify-between gap-3 rounded border p-3"
              >
                <div className="min-w-0">
                  <p className="font-medium break-all">{file.name}</p>

                  <p className="text-sm text-gray-500">
                    {(file.size / (1024 * 1024)).toFixed(2)} MB
                  </p>
                </div>

                <button
                  onClick={() => downloadFile(file)}
                  className="shrink-0 rounded bg-black px-4 py-2 text-white"
                >
                  Download
                </button>
              </div>
            ))}
          </div>
        )}
      </div>
    </main>
  )
}

export default Receiver
