import { tr, displayName, locale } from "../i18n";
import { useState } from "react";
import { Context, fmt, request, uuid, when } from "../api";
import { Panel, Sheet, useAction, Empty } from "../ui";
import {
  DownloadJSON,
  Range,
  Rows,
  Summary,
  names,
  ratio,
  useInsight,
} from "./shared";

type Allocation = { Input: number; Output: number; Micros: number };
type Cost = {
  Cluster: string;
  GPUSeconds: number;
  UnpricedGPUSeconds: number;
  GapSeconds: number;
  IdleGPUSeconds: number;
  Rate: { Version: number; Effective: number; MicrosPerGPUHour: number };
  Advice: string;
  Tokens: number;
  Micros: number;
  MeteredMicros: number;
  MicrosPerMillion: number | null;
  Allocations: Record<string, Allocation>;
};
type Bill = {
  Clusters: Cost[];
  Micros: number;
  Currency: string;
  Scope: string;
};
const money = (n: number) =>
  "¥" +
  (n / 1000000).toLocaleString(locale, {
    minimumFractionDigits: 2,
    maximumFractionDigits: 6,
  });
const duration = (n: number) =>
  n > 0 && n < 360 ? fmt(n) + tr(" 秒") : fmt(n / 3600) + tr(" 小时");

function RateEditor({
  row,
  done,
  close,
}: {
  row: Cost;
  done: () => void;
  close: () => void;
}) {
  const { busy, run, error } = useAction();
  const rate = row.Rate;
  const [id] = useState(uuid);
  return (
    <Sheet title={tr("调整单价 · ") + row.Cluster} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const amount = Number(new FormData(e.currentTarget).get("price"));
          run(async () => {
            await request(
              "insights/rates",
              {
                RequestID: id,
                Cluster: row.Cluster,
                Version: rate.Version,
                MicrosPerGPUHour: Math.round(amount * 1e6),
              },
              rate.Version,
            );
            done();
          });
        }}
      >
        <label>
          {tr("单卡每小时（元）")}
          <input
            name="price"
            type="number"
            required
            min={0.000001}
            max={1000}
            step={0.000001}
            defaultValue={rate.Version ? rate.MicrosPerGPUHour / 1e6 : ""}
          />
        </label>
        {rate.Version > 0 && (
          <small>
            {tr("上次调整于 ")}
            {when(rate.Effective)}
          </small>
        )}
        <p className="note">
          {tr("保存后从下一个完整采样窗口开始计价。历史账单保持不变。")}
        </p>
        {error}
        <button className="primary" disabled={busy}>
          {tr("保存单价")}
        </button>
      </form>
    </Sheet>
  );
}

export function Costs({ o, notify }: Context) {
  const [days, setDays] = useState(1),
    [focus, choose] = useState(""),
    [edit, setEdit] = useState<Cost>();
  const {
    value: bill,
    status,
    reload,
  } = useInsight<Bill>(o, "costs?days=" + days);
  const rows = bill?.Clusters ?? [];
  const selected = rows.find((c) => c.Cluster === focus) ?? rows[0];
  const name = (id: string) =>
    displayName(
      o,
      o.Clusters.find((c) => c.ID === id),
    ) ?? id;
  const sum = (
    key:
      | "GPUSeconds"
      | "UnpricedGPUSeconds"
      | "IdleGPUSeconds"
      | "MeteredMicros",
  ) => rows.reduce((n, c) => n + c[key], 0);
  const missing = sum("UnpricedGPUSeconds");
  return (
    <div className="insight">
      <div className="insRow">
        <div className="flex wrap">
          <Range
            label={tr("账期")}
            value={days}
            select={setDays}
            options={[
              [1, tr("今天")],
              [7, tr("近 7 天")],
              [30, tr("近 30 天")],
            ]}
          />
          <small>
            {tr("UTC 自然日 · ")}
            {o.User.Scope}
            {tr(" · 人民币")}
          </small>
        </div>
        {bill && (
          <DownloadJSON
            data={bill}
            title={tr("导出费用明细")}
            name={"costs-" + o.User.Scope + "-" + days}
          />
        )}
      </div>
      {status}
      {bill && (
        <>
          <Summary
            items={[
              [
                tr("已计价 GPU 费用"),
                sum("GPUSeconds") > missing ? money(bill.Micros) : "—",
                missing
                  ? duration(missing) + tr(" 用量未定价")
                  : tr("仅覆盖有效采样窗口"),
              ],
              [
                tr("GPU 用量"),
                duration(sum("GPUSeconds")),
                tr("按实测卡数积分"),
              ],
              [
                tr("等效闲置"),
                ratio(sum("IdleGPUSeconds"), sum("GPUSeconds")),
                duration(sum("IdleGPUSeconds")),
              ],
              [
                tr("已分摊费用"),
                ratio(sum("MeteredMicros"), bill.Micros),
                tr("仅统计已上报 Token 的窗口"),
              ],
            ]}
          />
          <Panel
            title={tr("集群费用")}
            action={<small>{tr("选择集群查看分摊明细")}</small>}
          >
            {rows.length ? (
              <Rows
                headers={[
                  tr("集群"),
                  tr("当前单价 / 卡时"),
                  tr("GPU 用量"),
                  tr("闲置率"),
                  tr("已计费用"),
                  tr("每百万 Token"),
                  tr("建议"),
                ]}
              >
                {rows.map((c) => (
                  <tr
                    key={c.Cluster}
                    data-selected={c.Cluster === selected.Cluster}
                  >
                    <td>
                      <button
                        className="link"
                        onClick={() => choose(c.Cluster)}
                      >
                        {name(c.Cluster)}
                      </button>
                    </td>
                    <td>
                      {c.Rate.Version
                        ? money(c.Rate.MicrosPerGPUHour)
                        : tr("未定价")}
                    </td>
                    <td>{duration(c.GPUSeconds)}</td>
                    <td>{ratio(c.IdleGPUSeconds, c.GPUSeconds)}</td>
                    <td>
                      {c.GPUSeconds > c.UnpricedGPUSeconds
                        ? money(c.Micros)
                        : "—"}
                    </td>
                    <td>
                      {c.MicrosPerMillion == null
                        ? "—"
                        : money(c.MicrosPerMillion)}
                    </td>
                    <td>{names[c.Advice]}</td>
                  </tr>
                ))}
              </Rows>
            ) : (
              <Empty>{tr("集群接入后可配置费率")}</Empty>
            )}
          </Panel>
          {selected && (
            <Panel
              title={tr("模型分摊")}
              action={
                <div className="flex wrap">
                  <small>{name(selected.Cluster)}</small>
                  {o.User.Role === "operator" && (
                    <button onClick={() => setEdit(selected)}>
                      {tr("调整单价")}
                    </button>
                  )}
                </div>
              }
            >
              <div className="insPad">
                <div className="flex wrap">
                  <small>
                    {tr("未分摊 ")}
                    {money(selected.Micros - selected.MeteredMicros)}
                  </small>
                  <small>
                    {tr("未定价 ")}
                    {duration(selected.UnpricedGPUSeconds)}
                  </small>
                  <small>
                    {tr("断采 ")}
                    {duration(selected.GapSeconds)}
                  </small>
                </div>
              </div>
              {Object.keys(selected.Allocations).length ? (
                <Rows
                  headers={[
                    tr("模型"),
                    tr("输入 Token"),
                    tr("输出 Token"),
                    tr("分摊金额"),
                    tr("占已分摊费用"),
                  ]}
                >
                  {Object.entries(selected.Allocations).map(([id, v]) => (
                    <tr key={id}>
                      <td>{id}</td>
                      <td>{fmt(v.Input)}</td>
                      <td>{fmt(v.Output)}</td>
                      <td>{money(v.Micros)}</td>
                      <td>{ratio(v.Micros, selected.MeteredMicros)}</td>
                    </tr>
                  ))}
                </Rows>
              ) : (
                <Empty>{tr("等待计价窗口对应的 Token 用量上报")}</Empty>
              )}
              <div className="insPad">
                <p className="note">
                  {tr(
                    "相邻有效心跳用于估计 GPU 费用。模型按同一窗口的输入与输出 Token 总量分摊。闲置率由 GPU 利用率折算，合并实例前需复核高峰负载、冗余和服务目标。",
                  )}
                </p>
              </div>
            </Panel>
          )}
        </>
      )}
      {edit && (
        <RateEditor
          row={edit}
          close={() => setEdit(undefined)}
          done={() => {
            setEdit(undefined);
            notify(tr("单价已更新"));
            reload();
          }}
        />
      )}
    </div>
  );
}
