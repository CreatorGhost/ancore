import { ScheduledTransferStore } from '../ScheduledTransferStore';
import { ScheduledTransferService } from '../ScheduledTransferService';
import { RelayService } from '../../services/relayService';
import { MemoryNonceStore } from '../../store/nonceStore';

const VALID_KEY = 'a'.repeat(64);
const VALID_SIG = 'b'.repeat(128);
const ACCOUNT = 'GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF';
const RECIPIENT = 'GBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB';

function validBody(startAt: string, frequency: 'daily' | 'once' = 'daily') {
  return {
    accountAddress: ACCOUNT,
    to: RECIPIENT,
    amount: '10.5',
    asset: 'XLM',
    frequency,
    startAt,
    userApproved: true as const,
    relayPayload: {
      sessionKey: VALID_KEY,
      operation: 'relay_execute' as const,
      parameters: { to: RECIPIENT, amount: '10.5', asset: 'XLM' },
      signature: VALID_SIG,
      nonce: 1,
    },
  };
}

describe('ScheduledTransferService execution safeguards', () => {
  it('does not execute the same transfer concurrently', async () => {
    const store = new ScheduledTransferStore();
    const relayService = new RelayService({ verify: () => true });
    const service = new ScheduledTransferService(store, relayService);

    const transfer = await service.create(validBody(new Date().toISOString()), 'caller-a');
    expect(store.tryAcquireProcessing(transfer.id)).toBe(true);
    expect(store.tryAcquireProcessing(transfer.id)).toBe(false);
    store.releaseProcessing(transfer.id);
  });

  it('backs off recurring failures instead of hot-looping', async () => {
    const store = new ScheduledTransferStore();
    const relayService = {
      executeRelay: jest.fn().mockResolvedValue({
        success: false,
        error: { code: 'INVALID_SIGNATURE', message: 'bad sig' },
        gasUsed: 0,
      }),
    };
    const service = new ScheduledTransferService(store, relayService as never);
    const transfer = await service.create(validBody(new Date().toISOString()), 'caller-a');

    const beforeProcess = Date.now();
    await service.processDueTransfers(new Date());

    const updated = store.getById(transfer.id);
    expect(updated?.consecutiveFailures).toBe(1);
    expect(new Date(updated!.nextRunAt).getTime()).toBeGreaterThanOrEqual(beforeProcess);
    expect(await service.listExecutions(transfer.id, 'caller-a')).toHaveLength(1);
  });

  it('uses a fresh nonce on each recurring execution', async () => {
    const store = new ScheduledTransferStore();
    const nonceStore = new MemoryNonceStore();
    const approvedNonce = 1;
    const relayService = new RelayService(
      {
        verify: (_key: string, payload: string) => {
          const parsed = JSON.parse(Buffer.from(payload, 'hex').toString('utf8')) as {
            nonce: number;
          };
          return parsed.nonce === approvedNonce;
        },
      },
      undefined,
      undefined,
      undefined,
      { useMockSubmission: true },
      nonceStore
    );
    const service = new ScheduledTransferService(store, relayService);
    const start = new Date('2026-01-01T00:00:00.000Z');
    const transfer = await service.create(validBody(start.toISOString()), 'caller-a');

    expect(await service.processDueTransfers(start)).toBe(1);
    expect(await service.processDueTransfers(new Date('2026-01-02T00:00:00.000Z'))).toBe(1);

    const logs = await service.listExecutions(transfer.id, 'caller-a');
    expect(logs.filter((log) => log.outcome === 'success')).toHaveLength(2);
    expect(store.getById(transfer.id)?.status).toBe('active');
    expect(store.getById(transfer.id)?.consecutiveFailures).toBe(0);
    expect(() => nonceStore.assertFresh(VALID_KEY, approvedNonce)).toThrow('Nonce already used');
    expect(() => nonceStore.assertFresh(VALID_KEY, approvedNonce + 1)).toThrow(
      'Nonce already used'
    );
  });

  it('scopes pause/cancel/get to the owning caller', async () => {
    const store = new ScheduledTransferStore();
    const relayService = new RelayService({ verify: () => true });
    const service = new ScheduledTransferService(store, relayService);

    const transfer = await service.create(validBody('2099-01-01T00:00:00.000Z'), 'caller-a');

    expect((await service.get(transfer.id, 'caller-a'))?.id).toBe(transfer.id);
    expect(await service.get(transfer.id, 'caller-b')).toBeUndefined();
    expect(await service.pause(transfer.id, 'caller-b')).toBeUndefined();
    expect(await service.cancel(transfer.id, 'caller-b')).toBeUndefined();
  });

  it('records a failed one-time transfer as failed', async () => {
    const store = new ScheduledTransferStore();
    const relayService = {
      executeRelay: jest.fn().mockResolvedValue({
        success: false,
        error: { code: 'INVALID_SIGNATURE', message: 'bad sig' },
        gasUsed: 0,
      }),
    };
    const service = new ScheduledTransferService(store, relayService as never);
    const start = new Date('2026-01-01T00:00:00.000Z');
    const transfer = await service.create(validBody(start.toISOString(), 'once'), 'caller-a');

    expect(await service.processDueTransfers(start)).toBe(1);

    const updated = store.getById(transfer.id);
    expect(updated?.status).toBe('failed');
    expect(updated?.consecutiveFailures).toBe(1);
    expect(updated?.failureReason).toBe('bad sig');
    const executions = await service.listExecutions(transfer.id, 'caller-a');
    expect(executions).toHaveLength(1);
    expect(executions[0].outcome).toBe('failed');
    expect(executions[0].error).toBe('bad sig');
    expect(await service.processDueTransfers(new Date('2026-01-02T00:00:00.000Z'))).toBe(0);
  });

  it('records a successful one-time transfer as completed', async () => {
    const store = new ScheduledTransferStore();
    const relayService = {
      executeRelay: jest.fn().mockResolvedValue({
        success: true,
        transactionId: 'tx-once',
        gasUsed: 100,
      }),
    };
    const service = new ScheduledTransferService(store, relayService as never);
    const start = new Date('2026-01-01T00:00:00.000Z');
    const transfer = await service.create(validBody(start.toISOString(), 'once'), 'caller-a');

    expect(await service.processDueTransfers(start)).toBe(1);

    const updated = store.getById(transfer.id);
    expect(updated?.status).toBe('completed');
    expect(updated?.consecutiveFailures).toBe(0);
    expect(updated?.failureReason).toBeUndefined();
    const executions = await service.listExecutions(transfer.id, 'caller-a');
    expect(executions).toHaveLength(1);
    expect(executions[0].outcome).toBe('success');
    expect(executions[0].transactionId).toBe('tx-once');
  });

  it('does not re-execute a successful relay when post-relay bookkeeping fails', async () => {
    const store = new ScheduledTransferStore();
    const relayService = {
      executeRelay: jest.fn().mockResolvedValue({
        success: true,
        transactionId: 'tx-1',
        gasUsed: 100,
      }),
    };
    const service = new ScheduledTransferService(store, relayService as never);
    const start = new Date('2026-01-01T00:00:00.000Z');
    const transfer = await service.create(validBody(start.toISOString()), 'caller-a');

    const update = jest.spyOn(store, 'updateAfterExecution').mockImplementationOnce(() => {
      throw new Error('db unavailable');
    });

    // Tick 1: relay succeeds, schedule update rejects (caught per transfer).
    expect(await service.processDueTransfers(start)).toBe(0);
    // Tick 2: transfer still looks due, but the pending row blocks a second relay.
    expect(await service.processDueTransfers(new Date(start.getTime() + 1_000))).toBe(0);

    expect(relayService.executeRelay).toHaveBeenCalledTimes(1);
    expect(update).toHaveBeenCalledTimes(1);
    const executions = await service.listExecutions(transfer.id, 'caller-a');
    expect(executions).toHaveLength(1);
    expect(executions[0].outcome).toBe('pending');
    expect(executions[0].nonce).toBe(1);
    // The schedule was not advanced, and the execution row was not finalized:
    // both changes rolled back together.
    expect(store.getById(transfer.id)?.nextRunAt).toBe(start.toISOString());
    expect(store.getById(transfer.id)?.lastExecutionAt).toBeUndefined();
  });

  it('skips a transfer that has a pending execution left over from a restart', async () => {
    const store = new ScheduledTransferStore();
    const relayService = {
      executeRelay: jest.fn().mockResolvedValue({ success: true, transactionId: 'tx', gasUsed: 0 }),
    };
    const service = new ScheduledTransferService(store, relayService as never);
    const start = new Date('2026-01-01T00:00:00.000Z');
    const transfer = await service.create(validBody(start.toISOString()), 'caller-a');
    store.appendExecution({
      id: 'left-over',
      scheduledTransferId: transfer.id,
      executedAt: start.toISOString(),
      outcome: 'pending',
      nonce: 1,
    });

    expect(await service.processDueTransfers(start)).toBe(0);
    expect(relayService.executeRelay).not.toHaveBeenCalled();
    expect(store.isProcessing(transfer.id)).toBe(false);
  });

  it('writes the pending row with its nonce before relaying and finalizes it after', async () => {
    const store = new ScheduledTransferStore();
    let transferId = '';
    let seenAtRelay: string[] = [];
    const relayService = {
      executeRelay: jest.fn().mockImplementation(async () => {
        seenAtRelay = store.listExecutions(transferId).map((log) => `${log.outcome}:${log.nonce}`);
        return { success: true, transactionId: 'tx-2', gasUsed: 0 };
      }),
    };
    const service = new ScheduledTransferService(store, relayService as never);
    const start = new Date('2026-01-01T00:00:00.000Z');
    const transfer = await service.create(validBody(start.toISOString()), 'caller-a');
    transferId = transfer.id;

    expect(await service.processDueTransfers(start)).toBe(1);

    expect(seenAtRelay).toEqual(['pending:1']);
    const executions = await service.listExecutions(transfer.id, 'caller-a');
    expect(executions).toHaveLength(1);
    expect(executions[0]).toMatchObject({ outcome: 'success', transactionId: 'tx-2', nonce: 1 });
    expect(store.hasPendingExecution(transfer.id)).toBe(false);
    expect(store.getById(transfer.id)?.nextRunAt).toBe('2026-01-02T00:00:00.000Z');
  });

  it('closes the pending row as failed when executeRelay throws before submission', async () => {
    const store = new ScheduledTransferStore();
    const relayService = {
      executeRelay: jest
        .fn()
        .mockRejectedValueOnce(new Error('nonce store down'))
        .mockResolvedValueOnce({ success: true, transactionId: 'tx-3', gasUsed: 0 }),
    };
    const service = new ScheduledTransferService(store, relayService as never);
    const start = new Date('2026-01-01T00:00:00.000Z');
    const transfer = await service.create(validBody(start.toISOString()), 'caller-a');

    expect(await service.processDueTransfers(start)).toBe(0);
    expect(store.hasPendingExecution(transfer.id)).toBe(false);
    expect((await service.listExecutions(transfer.id, 'caller-a'))[0]).toMatchObject({
      outcome: 'failed',
      error: 'nonce store down',
    });

    // The transfer is retried on the next tick.
    expect(await service.processDueTransfers(start)).toBe(1);
    expect(relayService.executeRelay).toHaveBeenCalledTimes(2);
  });
});
