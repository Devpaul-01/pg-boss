import { expect } from 'vitest'
import * as helper from './testHelper.ts'
import { assertTruthy } from './testHelper.ts'
import { ctx } from './hooks.ts'
import { states } from '../src/index.ts'

describe('flow cancelOnParentFailure', function () {
  async function sendFlow (cancelOnParentFailure: boolean | undefined, retryLimit = 0) {
    const flow = await ctx.boss!.flow([
      { ref: 'parent', name: ctx.schema, options: { retryLimit } },
      { ref: 'child', name: ctx.schema, dependsOn: ['parent'] }
    ], cancelOnParentFailure === undefined ? {} : { cancelOnParentFailure })

    return flow
  }

  async function getState (id: string) {
    const job = await ctx.boss!.getJobById(ctx.schema, id)
    assertTruthy(job)
    return job
  }

  it('should cancel a blocked child when its parent fails permanently', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await sendFlow(true)

    const [parent] = await ctx.boss.fetch(ctx.schema)
    expect(parent.id).toBe(flow.parent)
    await ctx.boss.fail(ctx.schema, parent.id, new Error('permanent failure'))

    await ctx.boss.resolveFlow()

    const child = await getState(flow.child)
    expect(child.state).toBe(states.cancelled)
    expect(child.completedOn).not.toBeNull()
    expect(await ctx.boss.fetch(ctx.schema)).toHaveLength(0)
  })

  it('should cancel a blocked child when its parent is cancelled', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await sendFlow(true)

    await ctx.boss.cancel(ctx.schema, flow.parent)
    await ctx.boss.resolveFlow()

    expect((await getState(flow.child)).state).toBe(states.cancelled)
  })

  it('should leave a blocked child queued when the option is not set', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await sendFlow(undefined)

    await ctx.boss.cancel(ctx.schema, flow.parent)
    await ctx.boss.resolveFlow()

    const child = await getState(flow.child)
    expect(child.state).toBe(states.created)
    expect(child.blocked).toBe(true)
  })

  it('should leave a blocked child queued when the option is false', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await sendFlow(false)

    await ctx.boss.cancel(ctx.schema, flow.parent)
    await ctx.boss.resolveFlow()

    expect((await getState(flow.child)).state).toBe(states.created)
  })

  it('should not cancel a child while its parent is waiting for a retry', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await sendFlow(true, 1)

    const [parent] = await ctx.boss.fetch(ctx.schema)
    await ctx.boss.fail(ctx.schema, parent.id, new Error('transient failure'))
    expect((await getState(flow.parent)).state).toBe(states.retry)

    await ctx.boss.resolveFlow()

    const child = await getState(flow.child)
    expect(child.state).toBe(states.created)
    expect(child.blocked).toBe(true)
  })

  it('should not cancel a child while its parent is still running', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await sendFlow(true)

    await ctx.boss.fetch(ctx.schema)
    await ctx.boss.resolveFlow()

    expect((await getState(flow.child)).state).toBe(states.created)
  })

  it('should cancel a fan-in child when any one of its parents fails', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await ctx.boss.flow([
      { ref: 'a', name: ctx.schema, options: { retryLimit: 0 } },
      { ref: 'b', name: ctx.schema },
      { ref: 'child', name: ctx.schema, dependsOn: ['a', 'b'] }
    ], { cancelOnParentFailure: true })

    await ctx.boss.cancel(ctx.schema, flow.a)
    await ctx.boss.resolveFlow()

    expect((await getState(flow.child)).state).toBe(states.cancelled)

    // The other parent completing afterwards finds the child already settled and leaves it alone.
    const [b] = await ctx.boss.fetch(ctx.schema)
    expect(b.id).toBe(flow.b)
    await ctx.boss.complete(ctx.schema, b.id)
    await ctx.boss.resolveFlow()

    expect((await getState(flow.child)).state).toBe(states.cancelled)
  })

  it('should cancel a chain of descendants in one pass', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await ctx.boss.flow([
      { ref: 'root', name: ctx.schema },
      { ref: 'middle', name: ctx.schema, dependsOn: ['root'] },
      { ref: 'leaf', name: ctx.schema, dependsOn: ['middle'] }
    ], { cancelOnParentFailure: true })

    await ctx.boss.cancel(ctx.schema, flow.root)
    await ctx.boss.resolveFlow()

    expect((await getState(flow.middle)).state).toBe(states.cancelled)
    expect((await getState(flow.leaf)).state).toBe(states.cancelled)
  })

  it('should make a resumed child wait for its parent again', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const flow = await sendFlow(true)

    await ctx.boss.cancel(ctx.schema, flow.parent)
    await ctx.boss.resolveFlow()
    expect((await getState(flow.child)).state).toBe(states.cancelled)

    await ctx.boss.resume(ctx.schema, flow.child)
    await ctx.boss.resolveFlow()

    const child = await getState(flow.child)
    expect(child.state).toBe(states.created)
    expect(child.blocked).toBe(true)
    expect(await ctx.boss.fetch(ctx.schema)).toHaveLength(0)

    // Resuming the parent and completing it releases the child, as it does without the option.
    await ctx.boss.resume(ctx.schema, flow.parent)
    const [parent] = await ctx.boss.fetch(ctx.schema)
    expect(parent.id).toBe(flow.parent)
    await ctx.boss.complete(ctx.schema, parent.id)
    await ctx.boss.resolveFlow()

    const [released] = await ctx.boss.fetch(ctx.schema)
    expect(released.id).toBe(flow.child)
  })

  it('should free the singleton key of a cancelled child', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })
    await ctx.boss.createQueue(ctx.schema, { policy: 'short' })

    const flow = await ctx.boss.flow([
      { ref: 'parent', name: ctx.schema },
      { ref: 'child', name: ctx.schema, dependsOn: ['parent'], options: { singletonKey: 'k' } }
    ], { cancelOnParentFailure: true })

    await ctx.boss.cancel(ctx.schema, flow.parent)
    await ctx.boss.resolveFlow()
    expect((await getState(flow.child)).state).toBe(states.cancelled)

    const replacement = await ctx.boss.send(ctx.schema, null, { singletonKey: 'k' })
    expect(replacement).not.toBeNull()
  })

  it('should reject an option that is not a boolean', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    await expect(ctx.boss.flow([
      { ref: 'parent', name: ctx.schema },
      { ref: 'child', name: ctx.schema, dependsOn: ['parent'] }
    ], { cancelOnParentFailure: 'yes' as unknown as boolean })).rejects.toThrow('cancelOnParentFailure must be a boolean')
  })
})
