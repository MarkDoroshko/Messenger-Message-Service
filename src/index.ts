import { initSchema } from './db/messages'
import { startAmqp, closeAmqp } from './amqp/AmqpClient'
import { fastify } from './http/server'

async function main() {
    await initSchema()
    console.log('[message-service] schema ready')

    await startAmqp()

    const port = Number(process.env.PORT ?? 8080)
    await fastify.listen({ host: '0.0.0.0', port })

    const shutdown = async () => {
        console.log('[message-service] shutting down')
        await closeAmqp()
        await fastify.close()
        process.exit(0)
    }
    process.on('SIGINT', shutdown)
    process.on('SIGTERM', shutdown)
}

main().catch(err => {
    console.error('[message-service] fatal:', err)
    process.exit(1)
})
