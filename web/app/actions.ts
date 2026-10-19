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
