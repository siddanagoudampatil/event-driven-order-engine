/**
 * The order state machine as data: which status changes exist, who may make them and under which
 * write condition.
 */

import type { OrderStatus } from '#src/types';

/** Who may perform a transition. Every transition is a conditional write on the current status. */
export type TransitionOwner = 'api' | 'worker' | 'reconciler';

/** One allowed status change and the conditional write that guards it. */
export interface OrderTransition {
  /** `null`: the order is created in `to`. */
  readonly from: OrderStatus | null;
  readonly to: OrderStatus;
  readonly owners: readonly TransitionOwner[];
  /** The condition each owner's write puts on the Orders item. */
  readonly condition: string;
  readonly note: string;
}

/**
 * The order state machine. Anything not listed is forbidden. Stock is released only by the two
 * transitions into CANCELLED, in the same transaction that changes the status, so at most one
 * release can ever commit for an order.
 */
export const ORDER_TRANSITIONS: readonly OrderTransition[] = [
  {
    from: null,
    to: 'INVENTORY_RESERVED',
    owners: ['api'],
    condition: 'attribute_not_exists(orderId)',
    note: 'created with its reservations and ORDER_CREATED outbox event in one transaction',
  },
  {
    from: 'INVENTORY_RESERVED',
    to: 'PAYMENT_PENDING',
    owners: ['worker'],
    condition: '#s = :reserved AND (attribute_not_exists(reservationExpiresAt) OR reservationExpiresAt > :now)',
    note: 'claimed before the provider is called; never after the reservation deadline',
  },
  {
    from: 'INVENTORY_RESERVED',
    to: 'CANCELLED',
    owners: ['worker', 'reconciler'],
    condition: '#s = :reserved AND reservationExpiresAt <= :now',
    note: 'RESERVATION_EXPIRED: releases stock and emits ORDER_CANCELLED',
  },
  {
    from: 'PAYMENT_PENDING',
    to: 'PAID',
    owners: ['worker', 'reconciler'],
    condition: '#s = :pending',
    note: 'the provider approved the charge for the order key',
  },
  {
    from: 'PAYMENT_PENDING',
    to: 'CANCELLED',
    owners: ['worker', 'reconciler'],
    condition: '#s = :pending',
    note: 'a definitive decline or a confirmed void: releases stock and emits ORDER_CANCELLED',
  },
  {
    from: 'PAID',
    to: 'COMPLETED',
    owners: [],
    condition: '#s = :paid',
    note: 'reserved for fulfilment; nothing performs it yet',
  },
];

/** The transition from `from` to `to`, or undefined if the state machine does not allow it. */
export function findTransition(from: OrderStatus | null, to: OrderStatus): OrderTransition | undefined {
  return ORDER_TRANSITIONS.find((t) => t.from === from && t.to === to);
}

/** Whether the transition exists and, when `owner` is given, whether that component may perform it. */
export function isAllowedTransition(from: OrderStatus | null, to: OrderStatus, owner?: TransitionOwner): boolean {
  const t = findTransition(from, to);
  return t !== undefined && (owner === undefined || t.owners.includes(owner));
}

/** Statuses the reconciler watches; only these carry the ReconcileByDeadline index keys. */
export const LIVE_STATUSES: ReadonlySet<OrderStatus> = new Set(['INVENTORY_RESERVED', 'PAYMENT_PENDING']);
