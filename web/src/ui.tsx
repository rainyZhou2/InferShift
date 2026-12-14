import { tr } from "./i18n";
import { ReactNode, useEffect, useId, useRef, useState } from "react";
import { X, ChevronRight } from "lucide-react";
import { stateText } from "./api";
export function State({ value }: { value: string }) {
  return (
    <span className={"chip " + value}>
      <i />
      {stateText[value] || value}
    </span>
  );
}
export function Sheet({
  title,
  close,
  children,
  wide = false,
}: {
  title: string;
  close: () => void;
  children: ReactNode;
  wide?: boolean;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const el = dialog.current!;
    el.showModal();
    return () => el.close();
  }, []);
  return (
    <dialog
      aria-label={title}
      ref={dialog}
      className={wide ? "wide" : ""}
      onCancel={close}
      onClick={(e) => {
        if (e.target === dialog.current) close();
      }}
    >
      <div className="sheet">
        <header>
          <h2>{title}</h2>
          <button className="icon" onClick={close} aria-label={tr("关闭")}>
            <X />
          </button>
        </header>
        <div className="sheetBody">{children}</div>
      </div>
    </dialog>
  );
}
export function Panel({
  title,
  action,
  children,
  className = "",
}: {
  title: string;
  action?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={"panel " + className}>
      <header>
        <h2>{title}</h2>
        {action}
      </header>
      {children}
    </section>
  );
}
export function More({
  onClick,
  label = tr("查看全部"),
}: {
  onClick: () => void;
  label?: string;
}) {
  return (
    <button className="link" onClick={onClick}>
      {label}
      <ChevronRight size={14} />
    </button>
  );
}
export function Empty({ children }: { children: ReactNode }) {
  return <div className="empty">{children}</div>;
}
export function Spark({
  values,
  color,
  chart = false,
}: {
  values: number[];
  color: string;
  chart?: boolean;
}) {
  const id = useId(),
    w = chart ? 600 : 108,
    h = chart ? 158 : 45;
  const low = chart ? 0 : Math.min(...values),
    span = Math.max(1, Math.max(...values) - low);
  if (values.length < 2) return <span className="muted">—</span>;
  const points = values.map((v, i) => [
    (w * i) / (values.length - 1),
    h - 6 - ((v - low) / span) * (h - 12),
  ]);
  const d = points
    .map((p, i) => (i === 0 ? "M" + p.join(",") : "L" + p.join(",")))
    .join(" ");
  return (
    <svg
      className={chart ? "graph" : "spark"}
      viewBox={"0 0 " + w + " " + h}
      preserveAspectRatio="none"
      aria-hidden="true"
    >
      <defs>
        <linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
          <stop stopColor={color} stopOpacity=".22" />
          <stop offset="1" stopColor={color} stopOpacity="0" />
        </linearGradient>
      </defs>
      <path d={d + " V" + h + " H0 Z"} fill={"url(#" + id + ")"} />
      <path
        d={d}
        fill="none"
        stroke={color}
        strokeWidth="2"
        vectorEffect="non-scaling-stroke"
        strokeLinejoin="round"
        strokeLinecap="round"
      />
    </svg>
  );
}
export function JsonFile({
  name,
  required,
}: {
  name: string;
  required?: boolean;
}) {
  const [filename, select] = useState("");
  return (
    <span className="jsonFile">
      <input
        type="file"
        name={name}
        required={required}
        accept=".json,application/json"
        onChange={(event) => select(event.currentTarget.files?.[0]?.name ?? "")}
      />
      <span aria-hidden="true">{tr("选择文件")}</span>
      <span aria-hidden="true">{filename || tr("未选择文件")}</span>
    </span>
  );
}

export function useAction() {
  const [error, setError] = useState<Error>(),
    [busy, setBusy] = useState(false);
  const run = async (fn: () => Promise<void>) => {
    if (busy) return;
    setBusy(true);
    setError(undefined);
    try {
      await fn();
    } catch (err) {
      setError(err instanceof Error ? err : new Error(String(err)));
    } finally {
      setBusy(false);
    }
  };
  return {
    run,
    busy,
    error: error ? (
      <div className="error" role="alert">
        {error.message}
      </div>
    ) : null,
  };
}
