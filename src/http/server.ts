import Fastify from 'fastify'
import { getHistory } from '../db/messages'

export const fastify = Fastify({ logger: true })

fastify.get('/health', async () => ({ status: 'ok' }))

// History between current user (from Gateway-provided X-User-Id) and a peer.
fastify.get<{ Params: { peerId: string }; Querystring: { limit?: string } }>(
    '/messages/with/:peerId',
    async (request, reply) => {
        const userId = request.headers['x-user-id']
        if (!userId || Array.isArray(userId)) {
            return reply.code(401).send({ error: 'no user id' })
        }
        const peerId = request.params.peerId
        const limit = Math.min(200, Number(request.query.limit ?? 50) || 50)
        const items = await getHistory(userId, peerId, limit)
        return { items }
    }
)
