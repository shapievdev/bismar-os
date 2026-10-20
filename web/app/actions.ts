'use server';

import { revalidatePath } from 'next/cache';
import { connectRpc, ApiError } from '@/lib/api';

/**
 * Серверные действия. Вызываются из клиентских компонентов, но выполняются
 * на сервере — токен Keycloak не покидает сервер и не попадает в бандл.
 */

export interface ActionResult {
  ok: boolean;
  message: string;
}

/**
 * Одобрение или отклонение крупного заказа.
 *
 * Действие НЕ меняет статус заказа напрямую: оно отправляет сигнал в Temporal,
 * а дальше workflow сам решает, что делать — подтвердить заказ или снять
 * резерв. Иначе при отклонении остаток остался бы висеть зарезервированным.
 */
export async function approveOrder(
  orderId: string,
  workflowId: string,
  approved: boolean,
  comment: string,
): Promise<ActionResult> {
  try {
    await connectRpc('/bismar.orders.v1.OrderService/ApproveOrder', {
      orderId,
      workflowId,
      approved,
      comment,
    });
    revalidatePath('/orders');
    return {
      ok: true,
      message: approved
        ? 'Заказ одобрен, workflow продолжит выполнение'
        : 'Заказ отклонён, резерв будет снят',
    };
  } catch (e) {
    if (e instanceof ApiError) {
      return { ok: false, message: `Не удалось отправить сигнал: ${e.message}` };
    }
    return { ok: false, message: `Не удалось отправить сигнал: ${String(e)}` };
  }
}

export interface AskResult extends ActionResult {
  answer?: string;
  metrics?: Array<{ measure?: string; value?: string; cubeQuery?: string }>;
  knowledge?: Array<{ document?: string; section?: string; excerpt?: string }>;
  model?: string;
  inputTokens?: string;
  outputTokens?: string;
}

/** Вопрос AI-директору. Доступно только при поднятом профиле ai. */
export async function askDirector(
  director: string,
  question: string,
  conversationId: string,
): Promise<AskResult> {
  try {
    const res = await connectRpc<unknown, AskResult & { conversationId?: string }>(
      '/bismar.ai.v1.AiDirectorService/Ask',
      { director, question, conversationId },
    );
    return { ...res, ok: true, message: 'ok' };
  } catch (e) {
    const detail = e instanceof ApiError ? e.message : String(e);
    return {
      ok: false,
      message:
        `AI-директор недоступен: ${detail}. ` +
        'Профиль ai не поднят? Выполните make up-ai.',
    };
  }
}

export interface Proposal {
  proposalId: string;
  director: string;
  actionType: string;
  title: string;
  rationale: string;
  payloadJson?: string;
  status: string;
  workflowId?: string;
  createdAt?: string;
}

export interface ProposalsResult extends ActionResult {
  proposals: Proposal[];
}

/**
 * Предложения, ожидающие решения человека.
 *
 * Отдельный список, а не только карточка в чате: предложение создаётся
 * в одном разговоре, а решать его может другой человек в другое время —
 * иначе одобрение зависело бы от того, не закрыл ли автор вкладку.
 */
export async function listProposals(status = 'PROPOSAL_STATUS_AWAITING_APPROVAL'): Promise<ProposalsResult> {
  try {
    const res = await connectRpc<unknown, { proposals?: Proposal[] }>(
      '/bismar.ai.v1.AiDirectorService/ListProposals',
      { status, limit: 50 },
    );
    return { ok: true, message: 'ok', proposals: res.proposals ?? [] };
  } catch (e) {
    const detail = e instanceof ApiError ? e.message : String(e);
    return {
      ok: false,
      message:
        `Список предложений недоступен: ${detail}. ` +
        'Профиль ai не поднят? Выполните make up-ai.',
      proposals: [],
    };
  }
}

/**
 * Решение по предложению агента.
 *
 * Как и с заказами, действие не меняет данные напрямую: оно отправляет
 * сигнал в Temporal-workflow, который ждёт решения. Выполнение
 * одобренного действия — его работа, и поэтому оно переживает перезапуск
 * сервиса.
 */
export async function decideProposal(
  proposalId: string,
  approved: boolean,
  comment: string,
): Promise<ActionResult> {
  try {
    await connectRpc('/bismar.ai.v1.AiDirectorService/DecideProposal', {
      proposalId,
      approved,
      comment,
    });
    revalidatePath('/proposals');
    return {
      ok: true,
      message: approved
        ? 'Предложение одобрено, workflow выполнит действие'
        : 'Предложение отклонено, действие не выполнено',
    };
  } catch (e) {
    const detail = e instanceof ApiError ? e.message : String(e);
    return { ok: false, message: `Не удалось отправить решение: ${detail}` };
  }
}
