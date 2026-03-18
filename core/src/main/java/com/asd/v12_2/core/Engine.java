package com.asd.v12_2.core;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.book.SnapshotApplier;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.bus.codecs.MsgDecoder;
import com.asd.v12_2.core.exec.ExecutionEngine.ExecutionUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IExecutionUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IOrderUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IStatusUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.OrderStatusCode;
import com.asd.v12_2.core.exec.ExecutionEngine.OrderUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.StatusUpdate;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.replay.RebuildPolicy;
import com.asd.v12_2.core.replay.ReplaySnapshotRebuildCoordinator;
import com.asd.v12_2.core.strategy.StrategyContext;
import com.asd.v12_2.core.telemetry.CaptureStats;
import com.asd.v12_2.core.telemetry.CaptureSink;
import com.asd.v12_2.core.telemetry.CaptureWriter;
import com.asd.v12_2.core.telemetry.LatencyHistogram;
import com.asd.v12_2.core.telemetry.Metrics;
import com.asd.v12_2.core.telemetry.SyncCaptureWriter;
import com.asd.v12_2.core.time.TimeSource;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.agrona.concurrent.ManyToOneConcurrentArrayQueue;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/**
 * Single consumer thread: drains ring buffer, updates book/integrity, then delegates.
 * Zero-GC in the hot path.
 */
public final class Engine implements AutoCloseable {

    private final EngineConfig config;
    private final boolean forceReplayMode;
    private final ManyToOneRingBuffer ring;
    private final EventBus bus;
    private final StrategyContext handler;
    private final EngineConfig.IdleStrategy idleStrategy;
    private final long idleParkNs;
    private final DataIntegrityFsm integrity;
    private final OrderBookMboWindow book;
    private final SnapshotApplier snapshotApplier;
    private final ReplaySnapshotRebuildCoordinator replayRebuildCoordinator;
    private final CaptureSink captureWriter;
    private final AtomicBoolean captureClosed = new AtomicBoolean(false);
    private final OrderBookMboWindow.EntryView entryView = new OrderBookMboWindow.EntryView();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread consumer;
    // Zero-GC: pre-allocated slots + index queues (reused Integer refs, no allocation in hot path)
    private static final int ASYNC_POOL_SIZE = 64;
    private static final Integer[] INDEX_CACHE = new Integer[ASYNC_POOL_SIZE];
    static {
        for (int i = 0; i < ASYNC_POOL_SIZE; i++) {
            INDEX_CACHE[i] = Integer.valueOf(i);
        }
    }
    private final OrderUpdateSlot[] orderUpdateSlots = new OrderUpdateSlot[ASYNC_POOL_SIZE];
    private final ExecutionSlot[] executionSlots = new ExecutionSlot[ASYNC_POOL_SIZE];
    private final StatusSlot[] statusSlots = new StatusSlot[ASYNC_POOL_SIZE];
    private final ManyToOneConcurrentArrayQueue<Integer> freeOrderIndices = new ManyToOneConcurrentArrayQueue<>(ASYNC_POOL_SIZE);
    private final ManyToOneConcurrentArrayQueue<Integer> freeExecutionIndices = new ManyToOneConcurrentArrayQueue<>(ASYNC_POOL_SIZE);
    private final ManyToOneConcurrentArrayQueue<Integer> freeStatusIndices = new ManyToOneConcurrentArrayQueue<>(ASYNC_POOL_SIZE);
    private final ManyToOneConcurrentArrayQueue<Integer> pendingOrderIndices = new ManyToOneConcurrentArrayQueue<>(1024);
    private final ManyToOneConcurrentArrayQueue<Integer> pendingExecutionIndices = new ManyToOneConcurrentArrayQueue<>(512);
    private final ManyToOneConcurrentArrayQueue<Integer> pendingStatusIndices = new ManyToOneConcurrentArrayQueue<>(512);
    private volatile boolean closing = false;
    private volatile long closeDeadlineNs = 0L;
    private boolean droppingMbo = false;
    private DataIntegrityFsm.State lastState = DataIntegrityFsm.State.OK;
    /** Track whether we were in holdoff last check (to detect holdoff expiry) */
    private boolean lastInHoldoff = false;
    private volatile long currentLoopTimeNs = 0L;
    private volatile long currentSessionTimeNs = 0L;
    private volatile long processedEvents = 0L;
    private volatile long lastIntervalLocalTs = 0L;
    private volatile long intervalCount = 0L;
    private volatile long lastDispatchNs = 0L;
    private volatile int lastMsgType = 0;
    private volatile long lastEventTimestampNs = 0L;
    private final LatencyHistogram consumerLatency = new LatencyHistogram("consumer");
    private long suspectCount;
    private long dirtyCount;
    private long resyncCount;
    private long haltCount;
    private long overflowCount;
    private long controlResyncCount;
    // Counts MBO events observed while RESYNC without snapshot (previously dropped).
    private long mboDroppedDueToResync;
    private long mboAddSeen;
    private long mboReplaceSeen;
    private long mboCancelSeen;
    private long lastSeq;
    private long lastExchTs;
    private long maxTimestampDriftNs;
    private volatile boolean allowReplayTimestampRewind;
    private boolean replaySnapshotPendingEnd = false;
    private int replaySnapshotEndCountdown = 0;
    private final MessageHandler dispatchHandler = this::dispatch;
    private static final long TS_JITTER_TOLERANCE_NS = 100_000L; // 0.1ms tolerance for slight jitter
    private static final long ENGINE_HEARTBEAT_EVERY_INTERVALS = 50L;
    private static final int REPLAY_SNAPSHOT_END_AFTER_INTERVALS = 1;
    private long lastEngineHeartbeatInterval = 0L;
    private static final long RESYNC_TIMEOUT_NS = 30_000_000_000L;
    private static final int RESYNC_CLEAN_INTERVALS_TO_RECOVER = 10; // ~1 second of clean intervals
    private long resyncStartNs = 0L;
    private boolean resyncTimeoutTripped = false;
    private boolean integrityOkNotified = false;

    private Engine(StrategyContext handler, EngineConfig config) {
        this.handler = handler;
        this.config = config != null ? config : EngineConfig.defaults();
        this.forceReplayMode = this.config.forceReplayMode || (handler != null && handler.isForceReplayMode());
        this.idleStrategy = this.config.idleStrategy;
        this.idleParkNs = this.config.idleParkNs;
        this.allowReplayTimestampRewind = this.config.allowReplayTimestampRewind;
        this.integrity = new DataIntegrityFsm(this.config.orphanBudgetTokens, this.config.liqMismatchBudgetTokens);
        if (forceReplayMode) {
            this.integrity.setLiquidityMismatchSuspectThreshold(2);
            this.integrity.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);
            this.integrity.setReplayOrphanRequiresConsecutiveIntervals(true);
            this.integrity.setReplayRecoveryConvergencePolicy(
                    this.config.replayRecoveryQuietIntervals,
                    this.config.replayRecoveryStableOkIntervals,
                    this.config.replayRecoveryFailureConfirmIntervals,
                    this.config.replayRecoveryMaxUnstableIntervals);
        }
        this.integrity.setClock(this::eventNowNs);
        this.book = new OrderBookMboWindow(this.config.bookWindowTicks, integrity,
                this.config.allowOrphanReplaceUpsert, forceReplayMode);
        this.snapshotApplier = new SnapshotApplier(book);
        this.replayRebuildCoordinator = forceReplayMode
                ? new ReplaySnapshotRebuildCoordinator(RebuildPolicy.defaults())
                : null;
        if (this.replayRebuildCoordinator != null) {
            this.integrity.setReplayRebuildCallback(this.replayRebuildCoordinator);
        }
        this.captureWriter = createCaptureWriter(this.config);
        if (this.handler != null) {
            this.handler.bind(this.book, this.integrity);
            this.handler.setTimeSource(new TimeSource() {
                @Override
                public long nowLocalNs() {
                    return nowLocal();
                }

                @Override
                public long nowSessionNs() {
                    return nowSession();
                }
            });
        }
        ByteBuffer buf = ByteBuffer.allocateDirect(this.config.ringCapacityBytes + RingBufferDescriptor.TRAILER_LENGTH);
        this.ring = new ManyToOneRingBuffer(new org.agrona.concurrent.UnsafeBuffer(buf));
        this.bus = new AgronaRingBus(ring, this::handleProducerHalt);
        for (int i = 0; i < ASYNC_POOL_SIZE; i++) {
            orderUpdateSlots[i] = new OrderUpdateSlot();
            executionSlots[i] = new ExecutionSlot();
            statusSlots[i] = new StatusSlot();
            freeOrderIndices.offer(INDEX_CACHE[i]);
            freeExecutionIndices.offer(INDEX_CACHE[i]);
            freeStatusIndices.offer(INDEX_CACHE[i]);
        }
        this.consumer = new Thread(this::runLoop, "asd-engine-consumer");
        this.consumer.setDaemon(true);
        this.consumer.start();
        // Emit STARTUP control marker for capture validation
        if (this.captureWriter != null) {
            this.captureWriter.writeControlResync(Layouts.CONTROL_REASON_STARTUP);
        }
    }

    public static Engine start(StrategyContext handler) {
        return start(handler, EngineConfig.defaults());
    }

    public static Engine start(StrategyContext handler, EngineConfig config) {
        return new Engine(handler, config);
    }

    public EventBus bus() {
        return bus;
    }

    public void setAllowReplayTimestampRewind(boolean allow) {
        this.allowReplayTimestampRewind = allow;
    }

    public long nowLocal() {
        return currentLoopTimeNs;
    }

    public long nowSession() {
        return currentSessionTimeNs;
    }

    public int bookSize() {
        return book.size();
    }

    public boolean integrityOk() {
        return integrity.isOk();
    }

    public int bestBid() {
        return book.bestBid();
    }

    public int bestAsk() {
        return book.bestAsk();
    }

    /** Phase 5 acceptance: aggregated depth at price (for depth-at-BBO comparison in replay). */
    public int depthAt(boolean isBid, int price) {
        return book.depthAt(isBid, price);
    }

    private void runLoop() {
        try {
            int idleCount = 0;
            while (running.get() || closing) {
                int read = ring.read(dispatchHandler, 1024);
                drainAsyncEvents();
                if (read == 0) {
                    if (closing) {
                        if (ring.size() == 0 && asyncQueuesEmpty()) {
                            break;
                        }
                        if (closeDeadlineNs > 0L && System.nanoTime() >= closeDeadlineNs) {
                            break;
                        }
                    }
                    if (pendingOrderIndices.isEmpty() && pendingExecutionIndices.isEmpty() && pendingStatusIndices.isEmpty()) {
                        idleCount = idle(idleCount);
                    }
                } else {
                    idleCount = 0;
                }
            }
        } catch (Throwable t) {
            System.err.println("[ASD] Engine consumer crashed");
            t.printStackTrace(System.err);
            running.set(false);
            closing = true;
            droppingMbo = true;
            integrity.onOverflow();
            if (handler != null) {
                try {
                    handler.onHalt();
                } catch (Exception ignored) {
                }
            }
        } finally {
            closeCaptureOnce();
        }
    }

    private int idle(int idleCount) {
        int next = idleCount + 1;
        switch (idleStrategy) {
            case SPIN:
                Thread.onSpinWait();
                return next;
            case YIELD:
                Thread.yield();
                return next;
            case PARK:
                LockSupport.parkNanos(idleParkNs);
                return next;
            case BACKOFF:
            default:
                if (idleCount < 10) {
                    Thread.onSpinWait();
                } else if (idleCount < 20) {
                    Thread.yield();
                } else {
                    LockSupport.parkNanos(idleParkNs);
                }
                return next;
        }
    }

    private void dispatch(int msgTypeId, MutableDirectBuffer buffer, int index, int length) {
        long startNs = System.nanoTime();
        lastDispatchNs = startNs;
        lastMsgType = msgTypeId;
        processedEvents++;
        if (replayRebuildCoordinator != null) {
            integrity.setReplayRebuildInProgress(replayRebuildCoordinator.rebuildInProgress());
        }
        switch (msgTypeId) {
            case MsgTypes.MSG_MBO_ADD: {
                mboAddSeen++;
                long key = MsgDecoder.mboKey(buffer, index);
                int fp = MsgDecoder.mboFp(buffer, index);
                byte side = MsgDecoder.mboSide(buffer, index);
                boolean isBid = side == Layouts.SIDE_BID;
                int price = MsgDecoder.mboPrice(buffer, index);
                int size = MsgDecoder.mboSize(buffer, index);
                long exchTs = MsgDecoder.mboExchTs(buffer, index);
                long seq = MsgDecoder.mboSeq(buffer, index);
                noteEventTimestamp(exchTs);
                if (captureWriter != null) {
                    captureWriter.writeMboAdd(key, fp, side, price, size, exchTs, seq);
                }
                boolean dropMboResync = integrity.state() == DataIntegrityFsm.State.RESYNC
                        && !integrity.isSnapshotInProgress()
                        && !(replayRebuildCoordinator != null && replayRebuildCoordinator.rebuildInProgress());
                if (dropMboResync) {
                    mboDroppedDueToResync++;
                }
                if (droppingMbo) {
                    break;
                }
                if (checkTimestamp(exchTs)) {
                    break;
                }
                checkSequence(seq);
                book.onOrder(key, fp, price, size, isBid);
                if (replayRebuildCoordinator != null) {
                    replayRebuildCoordinator.onMboEvent(exchTs != 0L ? exchTs : currentLoopTimeNs);
                }
                if (handler != null) {
                    handler.onMboAdd(key, fp, side, price, size, exchTs, seq);
                }
                break;
            }
            case MsgTypes.MSG_MBO_REPLACE: {
                mboReplaceSeen++;
                long key = MsgDecoder.mboKey(buffer, index);
                int fp = MsgDecoder.mboFp(buffer, index);
                byte side = MsgDecoder.mboSide(buffer, index);
                int price = MsgDecoder.mboPrice(buffer, index);
                int size = MsgDecoder.mboSize(buffer, index);
                long exchTs = MsgDecoder.mboExchTs(buffer, index);
                long seq = MsgDecoder.mboSeq(buffer, index);
                noteEventTimestamp(exchTs);
                if (captureWriter != null) {
                    captureWriter.writeMboReplace(key, fp, side, price, size, exchTs, seq);
                }
                boolean dropMboResyncReplace = integrity.state() == DataIntegrityFsm.State.RESYNC
                        && !integrity.isSnapshotInProgress()
                        && !(replayRebuildCoordinator != null && replayRebuildCoordinator.rebuildInProgress());
                if (dropMboResyncReplace) {
                    mboDroppedDueToResync++;
                }
                if (droppingMbo) {
                    break;
                }
                if (checkTimestamp(exchTs)) {
                    break;
                }
                checkSequence(seq);
                boolean ok = book.replace(key, fp, price, size, side);
                if (replayRebuildCoordinator != null) {
                    replayRebuildCoordinator.onMboEvent(exchTs != 0L ? exchTs : currentLoopTimeNs);
                }
                byte resolvedSide = side;
                if (resolvedSide == Layouts.SIDE_UNKNOWN && book.load(key, fp, entryView)) {
                    resolvedSide = (byte) (entryView.isBid ? Layouts.SIDE_BID : Layouts.SIDE_ASK);
                }
                if (handler != null && ok) {
                    handler.onMboReplace(key, fp, resolvedSide, price, size, exchTs, seq);
                }
                break;
            }
            case MsgTypes.MSG_MBO_CANCEL: {
                mboCancelSeen++;
                long key = MsgDecoder.cancelKey(buffer, index);
                int fp = MsgDecoder.cancelFp(buffer, index);
                long exchTs = MsgDecoder.cancelExchTs(buffer, index);
                long seq = MsgDecoder.cancelSeq(buffer, index);
                noteEventTimestamp(exchTs);
                if (captureWriter != null) {
                    captureWriter.writeMboCancel(key, fp, exchTs, seq);
                }
                boolean dropMboResyncCancel = integrity.state() == DataIntegrityFsm.State.RESYNC
                        && !integrity.isSnapshotInProgress()
                        && !(replayRebuildCoordinator != null && replayRebuildCoordinator.rebuildInProgress());
                if (dropMboResyncCancel) {
                    mboDroppedDueToResync++;
                }
                if (droppingMbo) {
                    break;
                }
                if (checkTimestamp(exchTs)) {
                    break;
                }
                checkSequence(seq);
                book.onCancel(key, fp);
                if (replayRebuildCoordinator != null) {
                    replayRebuildCoordinator.onMboEvent(exchTs != 0L ? exchTs : currentLoopTimeNs);
                }
                if (handler != null) {
                    handler.onMboCancel(key, fp, exchTs, seq);
                }
                break;
            }
            case MsgTypes.MSG_MBO_DEPTH: {
                byte side = MsgDecoder.depthSide(buffer, index);
                int price = MsgDecoder.depthPrice(buffer, index);
                int size = MsgDecoder.depthSize(buffer, index);
                long exchTs = MsgDecoder.depthExchTs(buffer, index);
                long seq = MsgDecoder.depthSeq(buffer, index);
                noteEventTimestamp(exchTs);
                if (captureWriter != null) {
                    captureWriter.writeMboDepth(side, price, size, exchTs, seq);
                }
                if (droppingMbo) {
                    break;
                }
                if (checkTimestamp(exchTs)) {
                    break;
                }
                if (handler != null) {
                    handler.onDepth(side, price, size, exchTs, seq);
                }
                break;
            }
            case MsgTypes.MSG_TRADE: {
                long localTs = MsgDecoder.tradeLocalTs(buffer, index);
                currentLoopTimeNs = localTs;
                int price = MsgDecoder.tradePrice(buffer, index);
                int size = MsgDecoder.tradeSize(buffer, index);
                boolean bidAggressor = book.normalizeTradeAggressorToBook(price,
                        MsgDecoder.tradeBidAggressor(buffer, index));
                long exchTs = MsgDecoder.tradeExchTs(buffer, index);
                noteEventTimestamp(exchTs != 0L ? exchTs : localTs);
                if (captureWriter != null) {
                    captureWriter.writeTrade(price, size, bidAggressor, exchTs, localTs);
                }
                if (droppingMbo) {
                    break;
                }
                int remaining = book.onTrade(price, size, bidAggressor);
                if (remaining > config.liqMismatchToleranceLots) {
                    integrity.onLiquidityMismatch(price, remaining);
                }
                if (handler != null) {
                    handler.onTrade(price, size, bidAggressor, exchTs, currentLoopTimeNs);
                }
                break;
            }
            case MsgTypes.MSG_INTERVAL: {
                long localTs = MsgDecoder.intervalLocalTs(buffer, index);
                currentLoopTimeNs = localTs;
                lastIntervalLocalTs = localTs;
                intervalCount++;
                noteEventTimestamp(localTs);
                if (captureWriter != null) {
                    captureWriter.writeInterval(localTs);
                }
                DataIntegrityFsm.State prevState = integrity.state();
                integrity.onInterval(localTs);
                DataIntegrityFsm.State nextState = integrity.state();
                if (nextState != prevState && handler != null) {
                    handler.onIntegrityStateChange(nextState, localTs);
                    if (nextState == DataIntegrityFsm.State.OK) {
                        integrityOkNotified = true;
                    }
                }
                book.onIntervalTick();
                if (replayRebuildCoordinator != null) {
                    replayRebuildCoordinator.onInterval(localTs, integrity, book, () -> {
                        snapshotApplier.end();
                    });
                }
                if (handler != null) {
                    handler.onInterval(localTs);
                }
                maybeCompleteReplaySnapshot(localTs);
                checkResyncTimeout(localTs);
                logEngineHeartbeatIfNeeded();
                break;
            }
            case MsgTypes.MSG_CONTROL_RESYNC:
                int reason = MsgDecoder.controlReason(buffer, index);
                long localTs = currentLoopTimeNs;
                noteEventTimestamp(localTs);
                controlResyncCount++;
                if (captureWriter != null) {
                    captureWriter.writeControlResync(reason);
                }
                if (handler != null) {
                    handler.onControlResync(reason, localTs);
                }
                if (reason == Layouts.CONTROL_REASON_BUS_OVERFLOW) {
                    overflowCount++;
                    integrity.onOverflow();
                } else if (reason == Layouts.CONTROL_REASON_SNAPSHOT_START) {
                    boolean shouldBegin = integrity.state() != DataIntegrityFsm.State.RESYNC;
                    if (shouldBegin) {
                        integrity.beginResync();
                    }
                    integrity.onSnapshotStart();
                    if (forceReplayMode && replayRebuildCoordinator != null) {
                        snapshotApplier.beginReplayRebuild();
                    } else {
                        snapshotApplier.begin();
                    }
                    lastSeq = 0L;
                    lastExchTs = 0L;
                    // Option A: deterministic replay recovery – start rebuild so we bootstrap from stream
                    // instead of relying only on resync + fallback SNAPSHOT_END (reduces ORPHAN_UPDATE turbulence).
                    if (forceReplayMode && replayRebuildCoordinator != null) {
                        long nowNs = eventNowNs();
                        replayRebuildCoordinator.beginRebuild(nowNs, book, () -> {
                            snapshotApplier.beginReplayRebuild();
                            lastSeq = 0L;
                            lastExchTs = 0L;
                        });
                    }
                } else if (reason == Layouts.CONTROL_REASON_SNAPSHOT_END) {
                    integrity.onSnapshotEnd(localTs);
                    if (integrity.state() == DataIntegrityFsm.State.OK) {
                        mboDroppedDueToResync = 0;
                    }
                    snapshotApplier.end();
                    integrity.resyncComplete(true, localTs);
                }
                break;
            default:
                break;
        }
        enforceIntegrity();
        consumerLatency.record(System.nanoTime() - startNs);
    }

    private void enforceIntegrity() {
        DataIntegrityFsm.State state = integrity.state();
        boolean currentlyInHoldoff = integrity.isInHoldoff();

        boolean enteredSuspect = state == DataIntegrityFsm.State.SUSPECT
                && lastState != DataIntegrityFsm.State.SUSPECT;
        boolean enteredDirty = state == DataIntegrityFsm.State.DIRTY
                && lastState != DataIntegrityFsm.State.DIRTY;
        boolean enteredResync = state == DataIntegrityFsm.State.RESYNC
                && lastState != DataIntegrityFsm.State.RESYNC;
        boolean enteredOk = state == DataIntegrityFsm.State.OK
                && lastState != DataIntegrityFsm.State.OK;
        boolean holdoffExpired = lastInHoldoff && !currentlyInHoldoff && state == DataIntegrityFsm.State.OK;

        if (enteredSuspect && handler != null) {
            handler.onIntegrityStateChange(DataIntegrityFsm.State.SUSPECT, currentLoopTimeNs);
        }

        if (enteredDirty) {
            if (handler != null) {
                handler.onIntegrityStateChange(DataIntegrityFsm.State.DIRTY, currentLoopTimeNs);
            }
            if (forceReplayMode && replayRebuildCoordinator != null) {
                snapshotApplier.clearForReplayRebuild();
            } else {
                snapshotApplier.clear();
            }
            lastSeq = 0L;
            lastExchTs = 0L;
            integrity.beginResync();
            state = integrity.state();
            if (forceReplayMode && replayRebuildCoordinator != null) {
                long nowNs = eventNowNs();
                replayRebuildCoordinator.beginRebuild(nowNs, book, () -> {
                    snapshotApplier.beginReplayRebuild();
                    lastSeq = 0L;
                    lastExchTs = 0L;
                });
            }
        }

        // Notify handler when entering OK state (but still in holdoff)
        if (enteredOk && handler != null && !integrityOkNotified) {
            if (currentlyInHoldoff) {
                System.out.println("[ASD][INTEGRITY] transition to OK with 200ms holdoff active"
                        + " from=" + integrity.recoveredFromState()
                        + " remaining=" + integrity.holdoffRemainingMs(currentLoopTimeNs) + "ms");
            }
            handler.onIntegrityStateChange(DataIntegrityFsm.State.OK, currentLoopTimeNs);
        }
        
        // Notify handler when holdoff expires (signals can now be activated)
        if (holdoffExpired && handler != null) {
            System.out.println("[ASD][INTEGRITY] holdoff expired - signals ungated");
            handler.onHoldoffExpired(currentLoopTimeNs);
        }

        if (enteredResync && resyncStartNs == 0L) {
            resyncStartNs = eventNowNs();
        }
        if (state != DataIntegrityFsm.State.RESYNC) {
            resyncStartNs = 0L;
        }
        if (state == DataIntegrityFsm.State.RESYNC && !integrity.isSnapshotRequested() && !resyncTimeoutTripped) {
            bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_REQUEST);
            integrity.markSnapshotRequested();
        }

        if (state != lastState) {
            if ((lastState == DataIntegrityFsm.State.OK && state == DataIntegrityFsm.State.SUSPECT)
                    || (lastState == DataIntegrityFsm.State.SUSPECT && state == DataIntegrityFsm.State.DIRTY)
                    || (state == DataIntegrityFsm.State.RESYNC && lastState != DataIntegrityFsm.State.RESYNC)) {
                System.err.println("[ASD][INTEGRITY] transition=" + lastState + "->" + state
                        + " reason=" + integrity.lastReason()
                        + " debug=" + integrity.debugState()
                        + " seq=" + lastSeq
                        + " exchTs=" + lastExchTs);
            }
            switch (state) {
                case SUSPECT:
                    suspectCount++;
                    break;
                case DIRTY:
                    dirtyCount++;
                    break;
                case RESYNC:
                    resyncCount++;
                    break;
                default:
                    break;
            }
        }
        droppingMbo = false;
        lastState = state;
        lastInHoldoff = currentlyInHoldoff;
        integrityOkNotified = false;
    }

    private void handleProducerHalt() {
        droppingMbo = true;
        integrity.onOverflow();
        snapshotApplier.clear();
        if (handler != null) {
            handler.onIntegrityStateChange(DataIntegrityFsm.State.DIRTY, currentLoopTimeNs);
            handler.onHalt();
        }
        DataIntegrityFsm.State prev = integrity.state();
        integrity.beginResync();
        DataIntegrityFsm.State next = integrity.state();
        if (prev != next) {
            System.err.println("[ASD][INTEGRITY] transition=" + prev + "->" + next
                    + " reason=" + integrity.lastReason()
                    + " debug=" + integrity.debugState()
                    + " seq=" + lastSeq
                    + " exchTs=" + lastExchTs);
        }
        if (handler != null) {
            handler.onIntegrityStateChange(DataIntegrityFsm.State.RESYNC, currentLoopTimeNs);
        }
    }

    public Metrics snapshotMetrics() {
        long p50 = consumerLatency.percentile(0.50);
        long p99 = consumerLatency.percentile(0.99);
        long p999 = consumerLatency.percentile(0.999);
        return new Metrics(suspectCount, dirtyCount, resyncCount, haltCount, overflowCount, controlResyncCount,
                maxTimestampDriftNs, p50 / 1_000L, p99 / 1_000L, p999 / 1_000L);
    }

    public long consumerThreadId() {
        Thread t = consumer;
        return t != null ? t.getId() : -1L;
    }

    public long processedEvents() {
        return processedEvents;
    }

    public long intervalCount() {
        return intervalCount;
    }

    public long mboAddSeen() {
        return mboAddSeen;
    }

    public long mboReplaceSeen() {
        return mboReplaceSeen;
    }

    public long mboCancelSeen() {
        return mboCancelSeen;
    }

    public long mboDroppedDueToResync() {
        return mboDroppedDueToResync;
    }

    public long lastIntervalLocalTs() {
        return lastIntervalLocalTs;
    }

    public long lastDispatchNs() {
        return lastDispatchNs;
    }

    public int lastMsgType() {
        return lastMsgType;
    }

    public long captureDroppedRecords() {
        return captureWriter != null ? captureWriter.droppedRecords() : 0L;
    }

    public CaptureStats captureStats() {
        return captureWriter != null ? captureWriter.captureStats() : CaptureStats.EMPTY;
    }

    public DataIntegrityFsm.State integrityState() {
        return integrity.state();
    }

    public String getDepthTradeDebugStats() {
        StrategyContext h = handler;
        return h != null ? h.getDepthTradeDebugStats() : "null";
    }

    public double debugAbsLastNextZAbs() {
        StrategyContext h = handler;
        return h != null ? h.debugAbsLastNextZAbs() : Double.NaN;
    }

    public int debugAbsUpdateCalls() {
        StrategyContext h = handler;
        return h != null ? h.debugAbsUpdateCalls() : -1;
    }

    public int debugAbsZUpdatedCount() {
        StrategyContext h = handler;
        return h != null ? h.debugAbsZUpdatedCount() : -1;
    }

    public DataIntegrityFsm.Reason integrityLastReason() {
        return integrity.lastReason();
    }

    public DataIntegrityFsm.Reason integrityAutoRebuildReason() {
        return integrity.autoRebuildEligibilityReason();
    }

    public DataIntegrityFsm.Reason integrityLastRecoveryFailureReason() {
        return integrity.lastRecoveryFailureReason();
    }

    public DataIntegrityFsm.Reason integrityLastHardFaultRecoveryFailureReason() {
        return integrity.lastHardFaultRecoveryFailureReason();
    }

    /** Replay rebuild (v12.2-BL): true while bootstrap/validate/holdoff in progress. */
    public boolean replayRebuildInProgress() {
        return replayRebuildCoordinator != null && replayRebuildCoordinator.rebuildInProgress();
    }

    /** Replay rebuild phase for telemetry (IDLE, RESETTING, BOOTSTRAP, VALIDATING, HOLDOFF, COMPLETE). */
    public ReplaySnapshotRebuildCoordinator.Phase replayRebuildPhase() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getPhase() : ReplaySnapshotRebuildCoordinator.Phase.IDLE;
    }

    /** Orphan count observed during last replay rebuild (telemetry). */
    public int replayRebuildOrphanCount() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getOrphanCountDuringRebuild() : 0;
    }

    /** Mismatch count observed during last replay rebuild (telemetry). */
    public int replayRebuildMismatchCount() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getMismatchCountDuringRebuild() : 0;
    }

    public long replayRebuildCompleteNs() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getRebuildCompleteNs() : 0L;
    }

    public long replayRebuildEventVersion() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getEventVersion() : 0L;
    }

    public String replayRebuildLatestEventLogLine() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.latestEventLogLine() : "[ASD][REPLAY_REBUILD] phase=IDLE";
    }

    public int replayRebuildBootstrapEventCount() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getBootstrapEventCount() : 0;
    }

    public int replayRebuildRetryCount() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getBootstrapRetries() : 0;
    }

    public String replayRebuildLastValidationReason() {
        return replayRebuildCoordinator != null ? replayRebuildCoordinator.getLastValidationReason() : "NONE";
    }

    public String integrityDebugState() {
        return integrity.debugState();
    }

    public int integrityOrphanCount() {
        return integrity.orphanCount();
    }

    public int integrityMismatchCount() {
        return integrity.mismatchCount();
    }

    public long integrityReplayRecoveryStableOkWindows() {
        return integrity.replayRecoveryStableOkWindows();
    }

    public long integrityReplayRecoveryFailures() {
        return integrity.replayRecoveryFailures();
    }

    public long integrityReplayHardFaultObserved() {
        return integrity.replayHardFaultObserved();
    }

    public long integrityReplayHardFaultSuppressedQuietWindow() {
        return integrity.replayHardFaultSuppressedQuietWindow();
    }

    public long integrityReplayHardFaultSuppressedBurstMemory() {
        return integrity.replayHardFaultSuppressedBurstMemory();
    }

    public long integrityReplayHardFaultRecoveryFailures() {
        return integrity.replayHardFaultRecoveryFailures();
    }

    public long integrityReplayStableOkWindowsAfterHardFault() {
        return integrity.replayStableOkWindowsAfterHardFault();
    }

    public long integrityReplayRecentBurstMemoryApplied() {
        return integrity.replayRecoveryRecentBurstMemoryApplied();
    }

    public long integrityReplayPostRebuildQuietSuppressions() {
        return integrity.replayPostRebuildQuietSuppressions();
    }

    public int integrityCrossedCount() {
        return integrity.crossedCount();
    }

    public int integrityCrossedTotalCount() {
        return integrity.crossedTotalCount();
    }

    public int integrityTimestampJitterCount() {
        return integrity.timestampJitterCount();
    }

    public int integritySeqGapCount() {
        return integrity.seqGapCount();
    }

    public int integrityOverflowCount() {
        return integrity.overflowCount();
    }

    public int integrityNegativeSizeCount() {
        return integrity.negativeSizeCount();
    }

    public int integrityLiquidityMismatchCount() {
        return integrity.liquidityMismatchCount();
    }

    public long integrityReplayTinyOrphanIntervalsIgnored() {
        return integrity.replayTinyOrphanIntervalsIgnored();
    }

    public long integrityReplayTinyMismatchIntervalsIgnored() {
        return integrity.replayTinyMismatchIntervalsIgnored();
    }

    public long integrityReplayMediumOrphanIntervalsIgnored() {
        return integrity.replayMediumOrphanIntervalsIgnored();
    }

    public long integrityReplayMediumMismatchIntervalsIgnored() {
        return integrity.replayMediumMismatchIntervalsIgnored();
    }

    public long integrityReplayBurstOrphanIntervalsIgnored() {
        return integrity.replayBurstOrphanIntervalsIgnored();
    }

    public long integrityReplayBurstMismatchIntervalsIgnored() {
        return integrity.replayBurstMismatchIntervalsIgnored();
    }

    public long integrityReplayRecentOrphanBurstMemoryApplied() {
        return integrity.replayRecentOrphanBurstMemoryApplied();
    }

    public long integrityReplayRecentMismatchBurstMemoryApplied() {
        return integrity.replayRecentMismatchBurstMemoryApplied();
    }

    public long integritySuspectTransitionsOrphanUpdate() {
        return integrity.suspectTransitionsOrphanUpdate();
    }

    public long integritySuspectTransitionsLiquidityMismatch() {
        return integrity.suspectTransitionsLiquidityMismatch();
    }

    public long integrityReplaySoftFastRecoverableSuspects() {
        return integrity.replaySoftFastRecoverableSuspects();
    }

    public long integrityReplaySoftFastRecoveries() {
        return integrity.replaySoftFastRecoveries();
    }

    public int integrityLastIntervalOrphanActivityCount() {
        return integrity.lastIntervalOrphanActivityCount();
    }

    public int integrityLastIntervalLiquidityMismatchCount() {
        return integrity.lastIntervalLiquidityMismatchCount();
    }

    public int integrityLastIntervalMismatchMaxRemaining() {
        return integrity.lastIntervalMismatchMaxRemaining();
    }

    public long integritySoftAnomalyCount() {
        return integrity.softAnomalyCount();
    }

    public long integrityHardAnomalyCount() {
        return integrity.hardAnomalyCount();
    }

    public int ringSizeBytes() {
        return ring.size();
    }

    public int orderTableMaxInsertProbeDepth() {
        return book.maxInsertProbeDepth();
    }

    public int orderTableMaxFindProbeDepth() {
        return book.maxFindProbeDepth();
    }

    public long orderTableFullCount() {
        return book.tableFullCount();
    }

    /** Phase 4 acceptance: guard mismatches in order table (key64 match, fp32 mismatch). Must be zero during replay. */
    public long orderTableGuardMismatchCount() {
        return book.guardMismatchCount();
    }

    public OrderBookMboWindow.Stats bookStats() {
        return book.stats();
    }

    public long bookTradesOutsideWindow() {
        return book.tradesOutsideWindow();
    }

    /**
     * Deterministic clock derived from producer-provided timestamps.
     */
    public long now() {
        return nowLocal();
    }

    OrderBookMboWindow getBook() {
        return book;
    }

    DataIntegrityFsm getIntegrity() {
        return integrity;
    }

    private void checkSequence(long seq) {
        if (seq <= 0) {
            return;
        }
        if (lastSeq != 0 && seq != lastSeq + 1) {
            integrity.onGap(lastSeq, seq);
        }
        lastSeq = seq;
    }

    private boolean checkTimestamp(long exchTs) {
        if (exchTs <= 0L) {
            return false;
        }
        currentSessionTimeNs = exchTs;
        if (currentLoopTimeNs != 0L) {
            long drift = Math.abs(currentLoopTimeNs - exchTs);
            if (drift > maxTimestampDriftNs) {
                maxTimestampDriftNs = drift;
            }
        }
        if (lastExchTs != 0L && exchTs + TS_JITTER_TOLERANCE_NS < lastExchTs) {
            if (allowReplayTimestampRewind) {
                handleReplayTimestampRewind();
                lastExchTs = exchTs;
                return true;
            }
            integrity.onTimestampJitter(lastExchTs, exchTs);
        }
        lastExchTs = exchTs;
        return false;
    }

    private void handleReplayTimestampRewind() {
        // If we're already in RESYNC with replay snapshot pending, complete immediately so we don't
        // wait for the next MSG_INTERVAL (replay often has many rewinds and few intervals).
        if (replaySnapshotPendingEnd && integrity.state() == DataIntegrityFsm.State.RESYNC) {
            replaySnapshotEndCountdown = 0;
            maybeCompleteReplaySnapshot(eventNowNs());
            return;
        }
        if (integrity.state() != DataIntegrityFsm.State.RESYNC) {
            integrity.beginResync();
        }
        integrity.markSnapshotRequested();
        integrity.onSnapshotStart();
        snapshotApplier.begin();
        lastSeq = 0L;
        lastExchTs = 0L;
        replaySnapshotPendingEnd = true;
        replaySnapshotEndCountdown = REPLAY_SNAPSHOT_END_AFTER_INTERVALS;
        if (handler != null) {
            handler.onControlResync(Layouts.CONTROL_REASON_SNAPSHOT_START, currentLoopTimeNs);
        }
    }

    private void maybeCompleteReplaySnapshot(long localTs) {
        if (!replaySnapshotPendingEnd) {
            return;
        }
        if (replaySnapshotEndCountdown > 0) {
            replaySnapshotEndCountdown--;
            if (replaySnapshotEndCountdown > 0) {
                return;
            }
        }
        replaySnapshotPendingEnd = false;
        integrity.onSnapshotEnd(localTs);
        if (integrity.state() == DataIntegrityFsm.State.OK) {
            mboDroppedDueToResync = 0;
        }
        snapshotApplier.end();
        integrity.resyncComplete(true, localTs);
        if (handler != null) {
            handler.onControlResync(Layouts.CONTROL_REASON_SNAPSHOT_END, localTs);
        }
    }

    private void noteEventTimestamp(long ts) {
        if (ts > 0L) {
            lastEventTimestampNs = ts;
        }
    }

    private void logEngineHeartbeatIfNeeded() {
        long count = intervalCount;
        if (count - lastEngineHeartbeatInterval < ENGINE_HEARTBEAT_EVERY_INTERVALS) {
            return;
        }
        lastEngineHeartbeatInterval = count;
        DataIntegrityFsm.State integrityState = integrity.state();
        String strategyState = "NONE";
        StrategyContext handlerRef = handler;
        if (handlerRef != null) {
            strategyState = String.valueOf(handlerRef.getStrategyFsm().state());
        }
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        int ringLag = ring.size();
        long dropped = captureWriter != null ? captureWriter.droppedRecords() : 0L;
        StringBuilder sb = new StringBuilder(200);
        sb.append("[ASD] engine-alive intervals=").append(count)
                .append(" thread=").append(Thread.currentThread().getName())
                .append(" lastEventTs=").append(lastEventTimestampNs)
                .append(" integrity=").append(integrityState)
                .append(" strategy=").append(strategyState)
                .append(" bestBid=").append(bestBid)
                .append(" bestAsk=").append(bestAsk)
                .append(" ringLagBytes=").append(ringLag)
                .append(" dropped=").append(dropped);
        System.out.println(sb.toString());
    }

    private void checkResyncTimeout(long nowNs) {
        if (integrity.state() != DataIntegrityFsm.State.RESYNC) {
            resyncTimeoutTripped = false; // Reset for next RESYNC
            return;
        }
        long start = resyncStartNs;
        if (start == 0L) {
            resyncStartNs = nowNs > 0L ? nowNs : eventNowNs();
            return;
        }
        long current = nowNs > 0L ? nowNs : eventNowNs();
        long elapsed = current - start;

        // Check for clean-interval-based recovery (faster path)
        if (integrity.canRecoverFromResync(RESYNC_CLEAN_INTERVALS_TO_RECOVER)) {
            System.out.println("[ASD][INTEGRITY] RESYNC recovered via clean intervals: "
                    + integrity.debugState());
            integrity.forceResyncComplete(current);
            resyncStartNs = 0L;
            resyncTimeoutTripped = false;
            if (handler != null) {
                handler.onIntegrityStateChange(DataIntegrityFsm.State.OK, current);
            }
            return;
        }

        // Timeout-based forced recovery (slower fallback)
        if (elapsed >= RESYNC_TIMEOUT_NS) {
            if (!resyncTimeoutTripped) {
                resyncTimeoutTripped = true;
                integrity.markSnapshotRequested();
                if (handler != null) {
                    handler.onResyncTimeout(current);
                }
            }
            // After timeout, force complete the resync
            System.out.println("[ASD][INTEGRITY] RESYNC force-completed via timeout: elapsed="
                    + (elapsed / 1_000_000L) + "ms " + integrity.debugState());
            integrity.forceResyncComplete(current);
            resyncStartNs = 0L;
            if (handler != null) {
                handler.onIntegrityStateChange(DataIntegrityFsm.State.OK, current);
            }
        }
    }

    @Override
    public void close() {
        closeGracefully(500L);
    }

    public void closeGracefully(long timeoutMs) {
        stopAcceptingEvents();
        closing = true;
        closeDeadlineNs = System.nanoTime() + Math.max(0L, timeoutMs) * 1_000_000L;
        running.set(false);
        consumer.interrupt();
        try {
            consumer.join(Math.max(0L, timeoutMs + 250L));
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        if (consumer.isAlive()) {
            CaptureStats stats = captureWriter != null ? captureWriter.captureStats() : CaptureStats.EMPTY;
            System.err.println("[ASD] ERROR: Engine close timed out; ringSizeBytes=" + ring.size()
                    + " captureStats=" + stats);
            return;
        }
        closeCaptureOnce();
    }

    private CaptureSink createCaptureWriter(EngineConfig config) {
        if (config == null || !config.captureEnabled) {
            return null;
        }
        if (config.capturePath == null || config.capturePath.isEmpty()) {
            return null;
        }
        Path capturePath = Path.of(config.capturePath);
        try {
            if (config.captureAsync) {
                return new CaptureWriter(capturePath, config.captureBufferBytes,
                        config.captureQueueDepth);
            }
            return new SyncCaptureWriter(capturePath, config.captureBufferBytes);
        } catch (IOException e) {
            System.err.println("[ASD] Capture init failed: path=" + capturePath);
            e.printStackTrace(System.err);
            return null;
        }
    }

    // Zero-GC: copy into pooled slot and enqueue index (reused Integer, no allocation)
    public void enqueueOrderUpdate(OrderUpdate update) {
        enqueueOrderUpdate(update, 0L);
    }

    public void enqueueOrderUpdate(OrderUpdate update, long localTs) {
        if (update == null) {
            return;
        }
        Integer idx = freeOrderIndices.poll();
        if (idx == null) {
            return; // Pool exhausted, drop event
        }
        orderUpdateSlots[idx.intValue()].copyFrom(update, resolveAsyncEventTimestamp(localTs));
        pendingOrderIndices.offer(idx);
    }

    public void enqueueOrderExec(ExecutionUpdate exec) {
        enqueueOrderExec(exec, 0L);
    }

    public void enqueueOrderExec(ExecutionUpdate exec, long localTs) {
        if (exec == null) {
            return;
        }
        Integer idx = freeExecutionIndices.poll();
        if (idx == null) {
            return;
        }
        executionSlots[idx.intValue()].copyFrom(exec, resolveAsyncEventTimestamp(localTs));
        pendingExecutionIndices.offer(idx);
    }

    public void enqueueStatusUpdate(StatusUpdate status) {
        enqueueStatusUpdate(status, 0L);
    }

    public void enqueueStatusUpdate(StatusUpdate status, long localTs) {
        if (status == null) {
            return;
        }
        Integer idx = freeStatusIndices.poll();
        if (idx == null) {
            return;
        }
        statusSlots[idx.intValue()].copyFrom(status, resolveAsyncEventTimestamp(localTs));
        pendingStatusIndices.offer(idx);
    }

    private void drainAsyncEvents() {
        // CRITICAL: Process executions FIRST to get fill price before order updates trigger bracket placement
        Integer idx;
        while ((idx = pendingExecutionIndices.poll()) != null) {
            ExecutionSlot slot = executionSlots[idx.intValue()];
            if (handler != null) {
                handler.onExecution(slot, slot.localTs);
            }
            slot.clear();
            freeExecutionIndices.offer(idx);
        }
        while ((idx = pendingOrderIndices.poll()) != null) {
            OrderUpdateSlot slot = orderUpdateSlots[idx.intValue()];
            if (handler != null) {
                handler.onOrderUpdate(slot, slot.localTs);
            }
            slot.clear();
            freeOrderIndices.offer(idx);
        }
        while ((idx = pendingStatusIndices.poll()) != null) {
            StatusSlot slot = statusSlots[idx.intValue()];
            if (handler != null) {
                handler.onStatus(slot, slot.localTs);
            }
            slot.clear();
            freeStatusIndices.offer(idx);
        }
    }

    private boolean asyncQueuesEmpty() {
        return pendingOrderIndices.isEmpty() && pendingExecutionIndices.isEmpty() && pendingStatusIndices.isEmpty();
    }

    private void stopAcceptingEvents() {
        if (bus instanceof AgronaRingBus) {
            ((AgronaRingBus) bus).haltForShutdown();
        }
    }

    private void closeCaptureOnce() {
        if (captureWriter == null) {
            return;
        }
        if (!captureClosed.compareAndSet(false, true)) {
            return;
        }
        try {
            // Emit SHUTDOWN control marker before closing for capture validation
            captureWriter.writeControlResync(Layouts.CONTROL_REASON_SHUTDOWN);
            captureWriter.close();
        } catch (Exception ignored) {
        }
    }

    private long resolveAsyncEventTimestamp(long localTs) {
        if (localTs > 0L) {
            return localTs;
        }
        if (currentLoopTimeNs > 0L) {
            return currentLoopTimeNs;
        }
        return currentSessionTimeNs;
    }

    private long eventNowNs() {
        if (currentLoopTimeNs > 0L) {
            return currentLoopTimeNs;
        }
        if (currentSessionTimeNs > 0L) {
            return currentSessionTimeNs;
        }
        return lastEventTimestampNs;
    }

    /** Mutable slot implementing IOrderUpdate; reused from pool. Zero allocation in hot path. */
    private static final class OrderUpdateSlot implements IOrderUpdate {
        long orderKey;
        int fingerprint;
        String orderId;
        String clientId;
        boolean isBuy;
        int filled;
        int unfilled;
        double averageFillPrice;
        OrderStatusCode status;
        long localTs;

        void copyFrom(OrderUpdate u, long ts) {
            orderKey = u.orderKey;
            fingerprint = u.fingerprint;
            orderId = u.orderId;
            clientId = u.clientId;
            isBuy = u.isBuy;
            filled = u.filled;
            unfilled = u.unfilled;
            averageFillPrice = u.averageFillPrice;
            status = u.status;
            localTs = ts;
        }

        void clear() {
            orderId = null;
            clientId = null;
        }

        @Override public long getOrderKey() { return orderKey; }
        @Override public int getFingerprint() { return fingerprint; }
        @Override public String getOrderId() { return orderId; }
        @Override public String getClientId() { return clientId; }
        @Override public boolean isBuy() { return isBuy; }
        @Override public int getFilled() { return filled; }
        @Override public int getUnfilled() { return unfilled; }
        @Override public double getAverageFillPrice() { return averageFillPrice; }
        @Override public OrderStatusCode getStatus() { return status; }
    }

    /** Mutable slot implementing IExecutionUpdate; reused from pool. */
    private static final class ExecutionSlot implements IExecutionUpdate {
        long orderKey;
        int fingerprint;
        String orderId;
        int size;
        double price;
        long localTs;

        void copyFrom(ExecutionUpdate u, long ts) {
            orderKey = u.orderKey;
            fingerprint = u.fingerprint;
            orderId = u.orderId;
            size = u.size;
            price = u.price;
            localTs = ts;
        }

        void clear() {
            orderId = null;
        }

        @Override public long getOrderKey() { return orderKey; }
        @Override public int getFingerprint() { return fingerprint; }
        @Override public String getOrderId() { return orderId; }
        @Override public int getSize() { return size; }
        @Override public double getPrice() { return price; }
    }

    /** Mutable slot implementing IStatusUpdate; reused from pool. */
    private static final class StatusSlot implements IStatusUpdate {
        double realizedPnl;
        int position;
        double averagePrice;
        long localTs;

        void copyFrom(StatusUpdate u, long ts) {
            realizedPnl = u.realizedPnl;
            position = u.position;
            averagePrice = u.averagePrice;
            localTs = ts;
        }

        void clear() {
            // no refs to null
        }

        @Override public double getRealizedPnl() { return realizedPnl; }
        @Override public int getPosition() { return position; }
        @Override public double getAveragePrice() { return averagePrice; }
    }
}
