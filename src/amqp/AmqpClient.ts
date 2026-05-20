import amqp, { Channel, ChannelModel } from 'amqplib'
import { v4 as uuid } from 'uuid'
import { saveMessage } from '../db/messages'
import { getPresence } from '../presence/PresenceClient'

export const EXCHANGE = 'messenger'
export const QUEUE_MESSAGE_SENT = 'message_queue'
export const RK_MESSAGE_SENT = 'message.sent'
export const RK_DELIVER_PREFIX = 'deliver.'

let conn: ChannelModel
let channel: Channel

async function connectWithRetry(url: string, attempts = 30, delayMs = 2000): Promise<ChannelModel> {
    let lastErr: unknown
    for (let i = 0; i < attempts; i++) {
        try {
            return await amqp.connect(url)
        } catch (e) {
            lastErr = e
            console.log(`[message-service] amqp connect retry ${i + 1}/${attempts}: ${(e as Error).message}`)
            await new Promise(r => setTimeout(r, delayMs))
        }
    }
    throw lastErr
}

export async function startAmqp() {
    const url = process.env.AMQP_URL ?? 'amqp://guest:guest@rabbitmq:5672'
    conn = await connectWithRetry(url)
    channel = await conn.createChannel()

    await channel.assertExchange(EXCHANGE, 'topic', { durable: true })
    await channel.assertQueue(QUEUE_MESSAGE_SENT, { durable: true })
    await channel.bindQueue(QUEUE_MESSAGE_SENT, EXCHANGE, RK_MESSAGE_SENT)

    await channel.prefetch(16)
    console.log('[message-service] amqp ready, consuming', QUEUE_MESSAGE_SENT)

    await channel.consume(QUEUE_MESSAGE_SENT, async (msg) => {
        if (!msg) return
        try {
            const payload = JSON.parse(msg.content.toString()) as {
                from: string
                to: string
                content: string
                clientMessageId?: string
            }
            const id = uuid()
            const saved = await saveMessage({
                id,
                from: payload.from,
                to: payload.to,
                content: payload.content,
            })

            const presence = await getPresence(payload.to).catch(() => null)
            if (presence && presence.status === 'online' && presence.instanceId) {
                const rk = RK_DELIVER_PREFIX + presence.instanceId
                channel.publish(EXCHANGE, rk, Buffer.from(JSON.stringify({
                    type: 'message',
                    id: saved.id,
                    from: saved.from,
                    to: saved.to,
                    content: saved.content,
                    createdAt: saved.createdAt,
                })), { persistent: false })
                console.log(`[message-service] routed message ${saved.id} to ${rk}`)
            } else {
                console.log(`[message-service] recipient ${payload.to} offline; message ${saved.id} stored`)
                // Stage 4 (push notifications) would publish message.notify here.
            }

            channel.ack(msg)
        } catch (err) {
            console.error('[message-service] consume failed:', err)
            channel.nack(msg, false, false)
        }
    })
}

export async function closeAmqp() {
    try { await channel?.close() } catch {}
    try { await conn?.close() } catch {}
}
