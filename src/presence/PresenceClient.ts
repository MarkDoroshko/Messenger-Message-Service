const PRESENCE_URL = process.env.PRESENCE_URL ?? 'http://presence-service:3000'

export interface PresenceInfo {
    status: 'online' | 'offline'
    lastSeen: string | null
    instanceId?: string | null
}

export async function getPresence(userId: string): Promise<PresenceInfo> {
    const res = await fetch(`${PRESENCE_URL}/presence/${userId}`)
    if (!res.ok) {
        throw new Error(`presence ${res.status}`)
    }
    const body = await res.json() as any
    return {
        status: body.status,
        lastSeen: body.lastSeen ?? null,
        instanceId: body.instanceId ?? null,
    }
}
