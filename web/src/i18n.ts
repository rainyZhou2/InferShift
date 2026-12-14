import english from "./en.json";

export type Message = keyof typeof english;
export type Locale = "zh-CN" | "en";
const preference = "infershift.language";

function initialLanguage(): Locale {
  try {
    const saved = localStorage.getItem(preference);
    if (saved === "zh-CN" || saved === "en") return saved;
  } catch {
    // Browsers may disable storage for the console origin.
  }
  for (const language of navigator.languages) {
    if (/^zh\b/i.test(language)) return "zh-CN";
    if (/^en\b/i.test(language)) return "en";
  }
  return "en";
}

export let locale = initialLanguage();

export function tr(message: Message | "", language: Locale = locale): string {
  return language === "en" && message ? english[message] : message;
}

function updateDocument() {
  document.documentElement.lang = locale;
  document.title = "InferShift · " + tr("推理集群控制台");
}
updateDocument();

export function switchLanguage() {
  locale = locale === "en" ? "zh-CN" : "en";
  updateDocument();
  try {
    localStorage.setItem(preference, locale);
  } catch {
    // Keep the selection in memory when persistence is unavailable.
  }
  return locale;
}

// Module-level label tables must resolve against the current language at read time.
export function localizedLabels<K extends string>(
  labels: Record<K, Message>,
): Record<K, string> {
  const result = {} as Record<K, string>;
  for (const key in labels) {
    const label = labels[key];
    Object.defineProperty(result, key, {
      enumerable: true,
      get: () => tr(label),
    });
  }
  return result;
}

const cities: Record<string, [string, string]> = {
  "shanghai-01": ["上海", "Shanghai"],
  "singapore-01": ["新加坡", "Singapore"],
  "tokyo-01": ["东京", "Tokyo"],
  "frankfurt-01": ["法兰克福", "Frankfurt"],
  "san-jose-01": ["圣何塞", "San Jose"],
  "virginia-01": ["弗吉尼亚", "Virginia"],
  "sao-paulo-01": ["圣保罗", "São Paulo"],
  "sydney-01": ["悉尼", "Sydney"],
};

export function displayName(
  overview: { Environment: string },
  cluster: { ID: string; Name: string } | undefined,
) {
  if (!cluster) return undefined;
  const city = cities[cluster.ID];
  return locale === "en" &&
    overview.Environment === "lab" &&
    city?.[0] === cluster.Name
    ? city[1]
    : cluster.Name;
}

export function incidentAdvice(text: string) {
  return Object.hasOwn(english, text) ? tr(text as Message) : text;
}
