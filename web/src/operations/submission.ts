import { tr } from "../i18n";
import { useState } from "react";
import { ApiError, request } from "../api";

type Submission = {
  body: Record<string, unknown> & { RequestID: string };
  id: string;
  version?: number;
  secret?: string;
};

export function useSubmission(path: string, dismissed?: () => void) {
  const [pending, setPending] = useState<Submission>();
  async function submit(create: () => Submission | Promise<Submission>) {
    const intent = pending ?? (await create());
    setPending(intent);
    try {
      const response = await request<{ ID: string }>(
        path,
        intent.body,
        intent.version,
      );
      if (response.data.ID !== intent.id)
        throw new Error(tr("提交回执与目标不一致"));
      setPending(undefined);
      return intent;
    } catch (error) {
      if (
        !pending &&
        error instanceof ApiError &&
        error.status >= 400 &&
        error.status < 500 &&
        error.status !== 408
      ) {
        setPending(undefined);
        dismissed?.();
        throw error;
      }
      throw new Error(tr("结果待核实，请按原内容重试。对象标识 ") + intent.id);
    }
  }
  return { pending, submit };
}
