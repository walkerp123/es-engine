package com.asd.v12_2.core.book;

/**
 * Phase 5: Per-price FIFO queue of order table slots (indices into OrderTable).
 * Head = front (first to fill on trade); tail = back. append() adds to tail; advanceHead() skips empty/tombstone.
 */
public final class QueueLevel {
    private int head = -1;
    private int tail = -1;

    public void clear() {
        head = -1;
        tail = -1;
    }

    public boolean isEmpty() {
        return head == -1;
    }

    public int head() {
        return head;
    }

    public void append(int orderIdx, OrderTable table) {
        if (head == -1) {
            head = orderIdx;
            tail = orderIdx;
            table.prev[orderIdx] = -1;
            table.next[orderIdx] = -1;
            return;
        }
        table.next[tail] = orderIdx;
        table.prev[orderIdx] = tail;
        table.next[orderIdx] = -1;
        tail = orderIdx;
    }

    public void detach(int orderIdx, OrderTable table) {
        int prev = table.prev[orderIdx];
        int next = table.next[orderIdx];
        if (prev != -1) {
            table.next[prev] = next;
        } else {
            head = next;
        }
        if (next != -1) {
            table.prev[next] = prev;
        } else {
            tail = prev;
        }
        table.prev[orderIdx] = -1;
        table.next[orderIdx] = -1;
    }

    public int advanceHead(OrderTable table) {
        int h = head;
        while (h != -1 && table.sizes[h] <= 0) {
            int next = table.next[h];
            table.prev[h] = -1;
            table.next[h] = -1;
            h = next;
        }
        head = h;
        if (head == -1) {
            tail = -1;
        } else {
            table.prev[head] = -1;
        }
        return head;
    }
}
