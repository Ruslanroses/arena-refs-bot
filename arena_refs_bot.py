"""
Are.na References Bot
---------------------
Раз в неделю находит новые визуальные референсы на основе Are.na досок
и отправляет их подписчикам в Telegram.

Поиск идёт один раз на каждый набор досок, а не на каждого подписчика:
у подписчиков из Gist доски одинаковые, и раньше один и тот же обход
повторялся по разу на человека (сотни повторных загрузок, обрыв по 6 ч).

Логика поиска (граф связей Are.na):
  1. Берёт все блоки из твоего исходного канала.
  2. Для каждого блока смотрит, в каких ещё каналах он встречается.
  3. Собирает блоки из этих «родственных» каналов.
  4. Ранжирует по частоте совпадений (чем в большем числе связанных
     каналов встречается блок, тем он релевантнее).
  5. Отфильтровывает уже виденное и отправляет топ N.
"""

import os
import json
import time
import random
import logging
import httpx
from datetime import datetime, date, timedelta
from pathlib import Path
from typing import Optional

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ── конфиг ────────────────────────────────────────────────────────────────────

ARENA_TOKEN          = os.environ["ARENA_TOKEN"]
TELEGRAM_BOT_TOKEN   = os.environ["TELEGRAM_BOT_TOKEN"]

# Подписчики: "chat_id:arena_slug,chat_id:arena_slug"
# Например: "278506234:interface-m0ymi5bf4dw,676321557:o_o-edoyoqb7e1m"
def _load_gist_subscribers(bot_name: str, default_slugs: list[str]) -> list[dict]:
    """Загружает подписчиков из GitHub Gist для данного бота."""
    gist_id = os.environ.get("GIST_ID", "")
    github_token = os.environ.get("GITHUB_TOKEN", "")
    if not gist_id or not github_token:
        return []
    try:
        r = httpx.get(
            f"https://api.github.com/gists/{gist_id}",
            headers={"Authorization": f"token {github_token}"},
            timeout=10,
        )
        r.raise_for_status()
        content = r.json()["files"]["subscribers.json"]["content"]
        data = json.loads(content)
        subs = []
        for s in data.get(bot_name, []):
            sub = {
                "chat_id": s["chat_id"],
                "slugs": default_slugs,
                "slug": default_slugs[0] if default_slugs else "",
            }
            # Per-subscriber DAILY_MIN/MAX (optional, D-02)
            # Cap at 100 to prevent accidental extreme values (T-03-04)
            if "daily_min" in s:
                sub["daily_min"] = min(int(s["daily_min"]), 100)
            if "daily_max" in s:
                sub["daily_max"] = min(int(s["daily_max"]), 100)
            subs.append(sub)
        log.info("Gist: загружено %d подписчиков для '%s'", len(subs), bot_name)
        return subs
    except Exception as e:
        log.warning("Не удалось загрузить Gist: %s", e)
        return []


def _parse_subscribers() -> list[dict]:
    raw = os.environ.get("SUBSCRIBERS", "")
    result = []
    if raw:
        for item in raw.split(","):
            item = item.strip()
            if ":" in item:
                chat_id, slugs_str = item.split(":", 1)
                slugs = [s.strip() for s in slugs_str.split("+") if s.strip()]
                result.append({"chat_id": chat_id.strip(), "slugs": slugs, "slug": slugs[0] if slugs else ""})

    # Загружаем новых подписчиков из Gist (только если BOT_NAME задан)
    bot_name = os.environ.get("BOT_NAME", "")
    default_slugs_raw = os.environ.get("DEFAULT_SLUGS", "")
    default_slugs = [s.strip() for s in default_slugs_raw.split("+") if s.strip()]
    if bot_name and default_slugs:
        existing_ids = {s["chat_id"] for s in result}
        for sub in _load_gist_subscribers(bot_name, default_slugs):
            if sub["chat_id"] not in existing_ids:
                result.append(sub)
                log.info("Новый подписчик из Gist: %s", sub["chat_id"])

    if result:
        return result
    # fallback: старый формат
    chat_ids_raw = os.environ.get("TELEGRAM_CHAT_IDS", os.environ.get("TELEGRAM_CHAT_ID", ""))
    slug = os.environ.get("SOURCE_CHANNEL_SLUG", "interface-m0ymi5bf4dw")
    return [{"chat_id": cid.strip(), "slugs": [slug], "slug": slug} for cid in chat_ids_raw.split(",") if cid.strip()]

SUBSCRIBERS: list = []
TELEGRAM_CHAT_ID: str = ""

# исходный канал (fallback для обратной совместимости)
SOURCE_CHANNEL_SLUG  = os.environ.get("SOURCE_CHANNEL_SLUG", "interface-m0ymi5bf4dw")

# канал, куда будем сохранять новые находки
OUTPUT_CHANNEL_SLUG  = os.environ.get("OUTPUT_CHANNEL_SLUG", SOURCE_CHANNEL_SLUG)

# сколько новых референсов отправлять каждый день
DAILY_MIN = int(os.environ.get("DAILY_MIN", 20))
DAILY_MAX = int(os.environ.get("DAILY_MAX", 40))
# Per-subscriber override: в Gist subscriber dict можно задать
# "daily_min": int и "daily_max": int (опциональные поля, макс. 100).
# Если не заданы — используются глобальные DAILY_MIN/DAILY_MAX.

# файл для хранения уже виденных block id
SEEN_IDS_FILE = Path(os.environ.get("SEEN_IDS_FILE", "seen_ids.json"))

CHANNELS_CACHE_FILE = Path(os.environ.get("CHANNELS_CACHE_FILE", "channels_cache.json"))
CHANNELS_CACHE_TTL_DAYS = 3

ARENA_BASE  = "https://api.are.na/v3"   # v2 объявлен устаревшим, серверам GitHub отвечает 403
TG_BASE     = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"
PER_PAGE    = 100   # максимум для Are.na API
RATE_SLEEP  = 0.2   # секунды между запросами: v3 разрешает 300 запросов в минуту

# DRY_RUN=1: всё ищет, но ничего не отправляет в Telegram и не пишет seen-файлы.
DRY_RUN = os.environ.get("DRY_RUN", "").strip() not in ("", "0", "false")

# Счётчик запросов к Are.na за запуск (для итоговой строки в логе).
ARENA_STATS = {"requests": 0, "refused": 0}

# ── Are.na API ────────────────────────────────────────────────────────────────

def arena_headers() -> dict:
    return {"Authorization": f"Bearer {ARENA_TOKEN}"}


def _rate_limit_wait(r: httpx.Response, attempt: int) -> int:
    """Сколько ждать после 429: до сброса счётчика, который называет сама Are.na."""
    try:
        wait = int(r.headers["x-ratelimit-reset"]) - int(time.time()) + 1
        if 0 < wait <= 120:
            return wait
    except (KeyError, ValueError):
        pass
    return 15 * (attempt + 1)


def normalize_block(b: dict) -> dict:
    """Приводит картинку блока из формата v3 к виду, который ждёт остальной код."""
    img = b.get("image")
    if img and "src" in img:
        b["image"] = {
            "display":  {"url": (img.get("medium") or {}).get("src") or img["src"]},
            "original": {"url": img["src"]},
        }
    return b


def arena_get(path: str, params: dict = None, retries: int = 8) -> dict:
    """GET-запрос к Are.na API с простым retry."""
    url = f"{ARENA_BASE}{path}"
    for attempt in range(retries):
        try:
            ARENA_STATS["requests"] += 1
            r = httpx.get(url, headers=arena_headers(), params=params, timeout=30)
            if r.status_code in (401, 403, 404, 410):
                # Отказ, а не временный сбой: повтор не поможет, а раньше
                # 8 повторов на каждый такой запрос растягивали запуск на часы.
                ARENA_STATS["refused"] += 1
                log.error("HTTP error %s for %s (без повторов)", r.status_code, url)
                return {}
            if r.status_code == 429:
                wait = _rate_limit_wait(r, attempt)
                log.warning("Rate limit, жду %ss…", wait)
                time.sleep(wait)
                continue
            if r.status_code in (502, 503, 504):
                wait = 5 * (attempt + 1)
                log.warning("Are.na %s, повтор через %ss…", r.status_code, wait)
                time.sleep(wait)
                continue
            r.raise_for_status()
            time.sleep(RATE_SLEEP)
            return r.json()
        except httpx.TransportError as e:
            # Таймаут или обрыв сети на секунду: повторяем, а не бросаем всю подборку.
            wait = 5 * (attempt + 1)
            log.warning("Сеть: %s, повтор через %ss…", e or type(e).__name__, wait)
            time.sleep(wait)
        except httpx.HTTPStatusError as e:
            log.error("HTTP error %s for %s", e.response.status_code, url)
            if attempt == retries - 1:
                return {}
            time.sleep(3)
    return {}


_CHANNEL_BLOCKS_MEMO: dict[str, list[dict]] = {}


def get_channel_blocks(slug: str) -> list[dict]:
    """Возвращает все блоки канала (постранично). Каждая доска грузится один раз за запуск."""
    if slug in _CHANNEL_BLOCKS_MEMO:
        return _CHANNEL_BLOCKS_MEMO[slug]
    blocks = _fetch_channel_blocks(slug)
    _CHANNEL_BLOCKS_MEMO[slug] = blocks
    return blocks


def _channel_page(channel: str | int, page: int) -> tuple[Optional[list[dict]], bool]:
    """Одна страница доски: (блоки без вложенных каналов, есть ли ещё). None — Are.na отказала."""
    # position_desc — тот же порядок (сначала старые), что отдавал v2.
    data = arena_get(f"/channels/{channel}/contents",
                     {"per": PER_PAGE, "page": page, "sort": "position_desc"})
    if "data" not in data:
        return None, False
    blocks = [normalize_block(b) for b in data["data"] if b.get("type") != "Channel"]
    return blocks, bool((data.get("meta") or {}).get("has_more_pages"))


def _fetch_channel_blocks(slug: str) -> list[dict]:
    log.info("Загружаю канал '%s'…", slug)
    blocks: list[dict] = []
    page, more = 1, True
    while more:
        batch, more = _channel_page(slug, page)
        blocks.extend(batch or [])
        log.info("  страница %d — итого блоков: %d", page, len(blocks))
        page += 1
    return blocks


def get_block_channels(block_id: int, max_pages: int = 3) -> list[dict]:
    """
    Возвращает каналы, в которых встречается данный блок.
    Ограничиваем max_pages, чтобы не делать слишком много запросов.
    """
    channels = []
    for page in range(1, max_pages + 1):
        data = arena_get(f"/blocks/{block_id}/connections", {"per": PER_PAGE, "page": page})
        channels.extend(data.get("data", []))
        if not (data.get("meta") or {}).get("has_more_pages"):
            break
    return channels


def load_channels_cache() -> dict:
    """Загружает channels_cache.json или возвращает пустой cache."""
    if not CHANNELS_CACHE_FILE.exists():
        return {"channels": {}}
    try:
        data = json.loads(CHANNELS_CACHE_FILE.read_text())
        if "channels" not in data:
            data["channels"] = {}
        log.info("channels_cache: %d каналов в кэше", len(data["channels"]))
        return data
    except Exception as e:
        log.warning("channels_cache: не удалось прочитать (%s), старт с пустого", e)
        return {"channels": {}}


def save_channels_cache(cache: dict) -> None:
    """Атомарная запись через tmp + rename."""
    cache["updated"] = datetime.utcnow().isoformat() + "Z"
    tmp = CHANNELS_CACHE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(cache))
    tmp.rename(CHANNELS_CACHE_FILE)
    log.info("channels_cache сохранён: %d каналов", len(cache.get("channels", {})))


def get_channel_block_ids_cached(channel_id: int, cache: dict) -> set[int]:
    """Возвращает block_ids канала с кэшем (3-дневный TTL).

    Cache hit → возврат из файла без API вызова.
    Cache miss или expired → вызов get_channel_block_ids + сохранение в cache.
    """
    key = str(channel_id)
    entry = cache.get("channels", {}).get(key)
    if entry:
        # Проверка TTL внутри файла (доп. защита сверху GHA cache)
        try:
            fetched = datetime.fromisoformat(entry["fetched_at"].rstrip("Z"))
            age_days = (datetime.utcnow() - fetched).total_seconds() / 86400
            if age_days < CHANNELS_CACHE_TTL_DAYS:
                log.info("Cache HIT: channel_id=%d (%d block_ids, age=%.1fd)",
                         channel_id, len(entry["block_ids"]), age_days)
                return set(entry["block_ids"])
            log.info("Cache EXPIRED: channel_id=%d (age=%.1fd)", channel_id, age_days)
        except Exception:
            pass  # bad timestamp — считаем miss
    # Cache MISS
    log.info("Cache MISS: channel_id=%d, фетчу из API", channel_id)
    ids = get_channel_block_ids(channel_id)
    if ids is None:
        return set()  # отказ Are.na не запоминаем: иначе доска 3 дня считалась бы пустой
    cache.setdefault("channels", {})[key] = {
        "block_ids": sorted(ids),
        "fetched_at": datetime.utcnow().isoformat() + "Z",
    }
    save_channels_cache(cache)
    return ids


def get_channel_block_ids(channel_id: int) -> Optional[set[int]]:
    """Быстро берём только id блоков из канала (первые 3 страницы). None — Are.na отказала."""
    ids: set[int] = set()
    for page in range(1, 4):
        blocks, more = _channel_page(channel_id, page)
        if blocks is None:
            return ids or None
        ids.update(b["id"] for b in blocks)
        if not more:
            break
    return ids


# ── поиск новых референсов ────────────────────────────────────────────────────

def discover_new_blocks(
    source_blocks: list[dict],
    known_ids: set[int],
    target_count: int,
    max_source_sample: int = 60,
    source_slugs: set[str] = None,
    blocks_per_slug: dict = None,
) -> list[dict]:
    """
    Граф-обход:
      source_blocks → смежные каналы → блоки из этих каналов
    Возвращает отсортированный по score список новых блоков.
    """
    channels_cache = load_channels_cache()

    source_ids = {b["id"] for b in source_blocks}
    all_known  = source_ids | known_ids

    # Сэмплируем поровну из каждой доски, чтобы все источники были представлены
    if blocks_per_slug and len(blocks_per_slug) > 1:
        per_slug = max(5, max_source_sample // len(blocks_per_slug))
        sample = []
        for slug_blocks in blocks_per_slug.values():
            s = slug_blocks.copy()
            random.shuffle(s)
            sample.extend(s[:per_slug])
        random.shuffle(sample)
        log.info("Сбалансированный сэмпл: %d блоков из %d досок (%d на доску)", len(sample), len(blocks_per_slug), per_slug)
    else:
        sample = source_blocks.copy()
        random.shuffle(sample)
        sample = sample[:max_source_sample]

    # block_id → {score, channel, sources} где sources — доски, от которых нашли этот блок
    candidates: dict[int, dict] = {}

    def _traverse_blocks(blocks_sample: list[dict], source_slug: str, stop_at: int) -> None:
        """Обходит граф от blocks_sample, тегирует кандидатов source_slug."""
        for i, block in enumerate(blocks_sample, 1):
            bid = block["id"]
            log.info("  [%d/%d] блок %s (из '%s') — ищу смежные каналы", i, len(blocks_sample), bid, source_slug)

            related_channels = get_block_channels(bid, max_pages=2)
            log.info("    найдено %d каналов", len(related_channels))

            for ch in related_channels:
                ch_id   = ch.get("id")
                ch_slug = ch.get("slug")
                if not ch_id or not ch_slug:
                    continue
                if source_slugs and ch_slug in source_slugs:
                    continue

                ch_block_ids = get_channel_block_ids_cached(ch_id, channels_cache)
                for new_id in ch_block_ids:
                    if new_id in all_known:
                        continue
                    if new_id not in candidates:
                        candidates[new_id] = {"score": 0, "channel": ch_slug, "sources": set()}
                    candidates[new_id]["score"] += 1
                    candidates[new_id]["sources"].add(source_slug)

            # early stop только в рамках этого slug'а
            slug_count = sum(1 for c in candidates.values() if source_slug in c["sources"])
            if slug_count >= stop_at:
                log.info("  достаточно кандидатов от '%s' (%d), перехожу к следующей доске", source_slug, slug_count)
                break

    if blocks_per_slug and len(blocks_per_slug) > 1:
        # Каждую доску обходим отдельно — гарантируем кандидатов от каждого источника
        per_slug_sample = max(5, max_source_sample // len(blocks_per_slug))
        per_slug_stop   = target_count * 8
        for slug, slug_blocks in blocks_per_slug.items():
            s = slug_blocks.copy()
            random.shuffle(s)
            log.info("Анализирую '%s' (%d блоков в сэмпле)…", slug, per_slug_sample)
            _traverse_blocks(s[:per_slug_sample], slug, per_slug_stop)
    else:
        log.info("Анализирую связи %d блоков…", len(sample))
        _traverse_blocks(sample, list(blocks_per_slug.keys())[0] if blocks_per_slug else "", target_count * 10)

    if not candidates:
        log.warning("Не найдено новых кандидатов.")
        return []

    # Balanced selection: берём поровну из каждой исходной доски
    if blocks_per_slug and len(blocks_per_slug) > 1:
        per_source = max(1, target_count // len(blocks_per_slug))
        selected = []
        selected_set = set()
        remainder = []  # кандидаты сверх квоты — добавим если не хватает

        for slug in blocks_per_slug:
            slug_cands = {bid: info for bid, info in candidates.items() if slug in info["sources"]}
            slug_sorted = sorted(slug_cands, key=lambda x: slug_cands[x]["score"], reverse=True)
            random.shuffle(slug_sorted[:per_source * 2])
            taken = [bid for bid in slug_sorted[:per_source * 2] if bid not in selected_set][:per_source]
            selected.extend(taken)
            selected_set.update(taken)
            log.info("  '%s' → %d кандидатов, выбрано %d", slug, len(slug_cands), len(taken))
            # остаток — на случай если другой источник пуст
            remainder.extend([bid for bid in slug_sorted[per_source:per_source * 4] if bid not in selected_set])

        # добираем из остатка если одна из досок дала мало
        if len(selected) < target_count:
            random.shuffle(remainder)
            for bid in remainder:
                if bid not in selected_set and len(selected) < target_count:
                    selected.append(bid)
                    selected_set.add(bid)

        random.shuffle(selected)
    else:
        sorted_ids = sorted(candidates.keys(), key=lambda x: candidates[x]["score"], reverse=True)
        top_ids    = sorted_ids[:target_count * 3]
        random.shuffle(top_ids[:target_count * 2])
        selected   = top_ids[:target_count]

    log.info("Отобрано %d новых блоков (из %d кандидатов)", len(selected), len(candidates))

    # загружаем полные данные блоков
    result = []
    for bid in selected:
        try:
            data = arena_get(f"/blocks/{bid}")
            if data.get("id"):
                result.append(normalize_block(data))
        except Exception as e:
            log.warning("Не удалось получить блок %s: %s", bid, e)

    # применяем умный фильтр
    result = smart_filter(result, candidates, target_count)
    save_channels_cache(channels_cache)
    return result


def smart_filter(blocks: list[dict], candidates: dict, target_count: int) -> list[dict]:
    """
    Умный фильтр без AI:
    1. Приоритет — блоки с картинками (image блоки)
    2. Фильтрация по score — только сильно связанные
    3. Дедупликация по домену источника
    4. Логирование статистики
    """
    images     = []
    links      = []
    other      = []
    seen_domains: set[str] = set()

    for block in blocks:
        bid     = block.get("id")
        score   = candidates.get(bid, {}).get("score", 0)
        channel = candidates.get(bid, {}).get("channel", "?")
        sources = candidates.get(bid, {}).get("sources", set())

        # Фильтр по минимальному score — берём только хорошо связанные
        if score < 2 and len(blocks) > target_count:
            log.debug("  SKIP block=%s score=%d channel=%s (low score)", bid, score, channel)
            continue

        img = block.get("image") or {}
        has_image = bool(
            (img.get("original") or {}).get("url") or
            (img.get("display") or {}).get("url")
        )

        source  = block.get("source") or {}
        src_url = source.get("url") or ""

        # Дедупликация по домену
        domain = ""
        if src_url:
            try:
                from urllib.parse import urlparse
                domain = urlparse(src_url).netloc
            except Exception:
                pass

        if domain and domain in seen_domains:
            log.debug("  SKIP block=%s domain=%s (duplicate domain)", bid, domain)
            continue
        if domain:
            seen_domains.add(domain)

        block_type = "image" if has_image else ("link" if src_url else "other")
        log.debug(
            "  OK   block=%s type=%-5s score=%d channel=%s sources=%s",
            bid, block_type, score, channel, "+".join(sorted(sources)),
        )

        if has_image:
            images.append(block)
        elif src_url:
            links.append(block)
        else:
            other.append(block)

    # Собираем: сначала картинки, потом ссылки, потом остальное
    filtered = images + links + other
    log.info(
        "Умный фильтр: %d картинок, %d ссылок, %d прочих → итого %d",
        len(images), len(links), len(other), len(filtered)
    )
    return filtered[:target_count]


# ── Telegram ──────────────────────────────────────────────────────────────────

# Последний отказ Telegram: (код, описание). Нужен, чтобы понять, почему
# подписчику не дошло: не открывал бота, заблокировал, удалил аккаунт.
TG_LAST_ERROR: dict = {"code": 0, "description": ""}


def _tg_post(method: str, payload: dict) -> bool:
    if DRY_RUN:
        log.info("DRY_RUN: %s → %s", method, payload.get("chat_id"))
        return True
    try:
        r = httpx.post(f"{TG_BASE}/{method}", json=payload, timeout=15)
    except httpx.HTTPError as e:
        TG_LAST_ERROR.update(code=0, description=str(e))
        return False
    if r.status_code == 200:
        return True
    try:
        desc = r.json().get("description", "")
    except Exception:
        desc = r.text[:200]
    TG_LAST_ERROR.update(code=r.status_code, description=desc)
    return False


def tg_send_message(text: str, parse_mode: str = "HTML", chat_id: str = "") -> bool:
    return _tg_post("sendMessage", {
        "chat_id":    chat_id or TELEGRAM_CHAT_ID,
        "text":       text,
        "parse_mode": parse_mode,
        "disable_web_page_preview": False,
    })


def tg_send_photo(url: str, caption: str, chat_id: str = "") -> bool:
    return _tg_post("sendPhoto", {
        "chat_id": chat_id or TELEGRAM_CHAT_ID,
        "photo":   url,
        "caption": caption,
        "parse_mode": "HTML",
    })


def block_image_url(block: dict) -> Optional[str]:
    """Пытается извлечь URL изображения из блока."""
    # image block
    img = block.get("image")
    if img:
        return (
            img.get("display", {}).get("url")
            or img.get("original", {}).get("url")
        )
    # attachment
    att = block.get("attachment")
    if att:
        return att.get("url")
    return None


def block_caption(block: dict) -> str:
    title   = block.get("title") or ""
    source  = block.get("source", {}) or {}
    src_url = source.get("url") or block.get("source_url") or ""
    arena_url = f"https://www.are.na/block/{block['id']}"

    parts = []
    if title:
        parts.append(f"<b>{title}</b>")
    if src_url:
        parts.append(f'<a href="{src_url}">источник</a>')
    parts.append(f'<a href="{arena_url}">Are.na</a>')
    return "  ·  ".join(parts)


# ── seen ids ──────────────────────────────────────────────────────────────────

def load_seen_ids(chat_id: str) -> set[int]:
    """Загружает seen_ids для подписчика с поддержкой 30-дневного rolling window.

    Поддерживает два формата:
    - flat list [int, ...] — старый формат, обратная совместимость (без фильтрации)
    - {"v": 2, "ids": {"block_id": "YYYY-MM-DD", ...}} — новый формат с датами
    """
    seen_file = Path(f"seen_{chat_id}.json")
    if not seen_file.exists():
        return set()
    data = json.loads(seen_file.read_text())

    # Обратная совместимость: старый flat list формат
    if isinstance(data, list):
        log.info("seen_%s: старый формат (flat list), %d IDs — миграция произойдёт при сохранении", chat_id, len(data))
        return set(data)

    # Новый v2 формат с датами — применяем 30-дневное окно
    cutoff = (date.today() - timedelta(days=30)).isoformat()
    valid = {int(bid) for bid, d in data.get("ids", {}).items() if d >= cutoff}
    total = len(data.get("ids", {}))
    log.info("seen_%s: %d IDs всего, %d в 30-дневном окне (cutoff=%s)", chat_id, total, len(valid), cutoff)
    return valid


def save_seen_ids(chat_id: str, all_ids: set[int]) -> None:
    """Сохраняет seen_ids в формате v2 с датами.

    При первом сохранении мигрирует старый flat list: присваивает всем старым IDs
    дату TODAY (per decision D-01 — плавный переход, блоки остаются исключёнными ещё 30 дней).
    Новые IDs (не в existing_dates) также получают сегодняшнюю дату.
    """
    seen_file = Path(f"seen_{chat_id}.json")
    today = date.today().isoformat()

    # Читаем существующие даты из файла
    existing_dates: dict[str, str] = {}
    if seen_file.exists():
        raw = json.loads(seen_file.read_text())
        if isinstance(raw, dict):
            # v2 формат — берём существующие даты
            existing_dates = raw.get("ids", {})
        else:
            # Миграция flat list: присваиваем всем старым IDs дату TODAY
            existing_dates = {str(bid): today for bid in raw}
            log.info("seen_%s: мигрирую flat list (%d IDs) в v2 формат, дата=%s", chat_id, len(raw), today)

    # Для каждого ID из all_ids: если нет в existing_dates — ставим сегодня
    merged = {**existing_dates}
    for bid in all_ids:
        if str(bid) not in merged:
            merged[str(bid)] = today

    seen_file.write_text(json.dumps({"v": 2, "ids": merged}))
    log.info("seen_%s сохранён: %d IDs (формат v2)", chat_id, len(merged))


# ── main ──────────────────────────────────────────────────────────────────────

def _sub_count(sub: dict) -> int:
    sub_min = sub.get("daily_min", DAILY_MIN)
    sub_max = sub.get("daily_max", DAILY_MAX)
    return random.randint(min(sub_min, sub_max), max(sub_min, sub_max))


def _group_subscribers(subscribers: list[dict]) -> list[tuple[list[str], list[dict]]]:
    """Группирует подписчиков по набору досок, сохраняя порядок первого появления."""
    groups: dict[tuple, list[dict]] = {}
    for sub in subscribers:
        slugs = sub.get("slugs") or [sub.get("slug", "")]
        key = tuple(s for s in slugs if s)
        groups.setdefault(key, []).append(sub)
    return [(list(k), v) for k, v in groups.items()]


def send_to_subscriber(chat_id: str, blocks: list[dict]) -> int:
    """Отправляет подборку одному подписчику. Возвращает число доставленных блоков.

    Если не дошёл даже заголовок, остальное не шлём: Telegram отказывает
    этому человеку целиком (не открывал бота, заблокировал, удалил аккаунт).
    """
    today = date.today().strftime("%d.%m.%Y")
    header = f"🗂 <b>Референсы на {today}</b>\nНашёл {len(blocks)} новых блоков на основе твоей доски."
    if not tg_send_message(header, chat_id=chat_id):
        log.warning("Недоступен %s: Telegram %s %s — подборку не шлю",
                    chat_id, TG_LAST_ERROR["code"], TG_LAST_ERROR["description"])
        return -1
    time.sleep(0.5)

    sent = 0
    for block in blocks:
        img_url   = block_image_url(block)
        caption   = block_caption(block)
        arena_url = f"https://www.are.na/block/{block['id']}"

        ok = False
        if img_url:
            ok = tg_send_photo(img_url, caption, chat_id=chat_id)
        if not ok:
            ok = tg_send_message(caption + f"\n{arena_url}", chat_id=chat_id)
        if ok:
            sent += 1
        time.sleep(0.4)
    return sent


def run_for_group(slugs: list[str], subs: list[dict], other_slugs: list[str], report: dict) -> None:
    """Один поиск на группу подписчиков с одинаковыми досками, потом рассылка каждому."""
    log.info("══ Группа: %d подписчиков, доски: %s ══", len(subs), ", ".join(slugs))

    blocks_per_slug: dict[str, list[dict]] = {}
    source_blocks: list[dict] = []
    for slug in slugs:
        blocks = get_channel_blocks(slug)
        if blocks:
            blocks_per_slug[slug] = blocks
            source_blocks.extend(blocks)
            log.info("Загружено %d блоков из '%s'", len(blocks), slug)
        else:
            log.warning("Доска '%s' пуста или недоступна", slug)

    if not source_blocks:
        for sub in subs:
            tg_send_message("😶 Не удалось загрузить доску. Попробую в следующий раз!", chat_id=sub["chat_id"])
            report["board_failed"] += 1
        return

    # Блоки из досок других групп не предлагаем: они и так придут тем подписчикам.
    exclude: set[int] = set()
    for other_slug in other_slugs:
        other_ids = {b["id"] for b in get_channel_blocks(other_slug)}
        exclude |= other_ids

    # Что уже видел хоть кто-то из группы, не предлагаем никому:
    # так вся группа получает одну и ту же свежую подборку.
    seen_by_sub = {sub["chat_id"]: load_seen_ids(sub["chat_id"]) for sub in subs}
    union_seen: set[int] = set().union(*seen_by_sub.values()) if seen_by_sub else set()
    counts = {sub["chat_id"]: _sub_count(sub) for sub in subs}
    pool_size = max(counts.values())

    log.info("Цель группы: %d блоков; исключено: доски других групп %d, уже видели %d",
             pool_size, len(exclude), len(union_seen))

    pool = discover_new_blocks(
        source_blocks, exclude | union_seen, pool_size,
        source_slugs=set(slugs), blocks_per_slug=blocks_per_slug,
    )
    pool = [b for b in pool if b.get("id")]
    log.info("Подборка группы: %d блоков", len(pool))

    for sub in subs:
        chat_id = sub["chat_id"]
        own = [b for b in pool if b["id"] not in seen_by_sub[chat_id]][:counts[chat_id]]
        if not own:
            tg_send_message("😶 Новых референсов в этот раз не нашлось. Попробую в следующий раз!", chat_id=chat_id)
            report["nothing_new"] += 1
            continue
        sent = send_to_subscriber(chat_id, own)
        if sent < 0:
            report["unreachable"] += 1
            continue
        log.info("Отправлено %s: %d блоков", chat_id, sent)
        report["delivered"] += 1
        if not DRY_RUN:
            save_seen_ids(chat_id, seen_by_sub[chat_id] | {b["id"] for b in own})


def run():
    global SUBSCRIBERS, TELEGRAM_CHAT_ID
    SUBSCRIBERS = _parse_subscribers()

    target_chat_id = os.environ.get("TARGET_CHAT_ID", "").strip()
    all_subscribers = list(SUBSCRIBERS)
    if target_chat_id:
        matching = [s for s in SUBSCRIBERS if s["chat_id"] == target_chat_id]
        if not matching:
            log.error("TARGET_CHAT_ID=%s не найден среди подписчиков — exit 1", target_chat_id)
            raise SystemExit(1)
        SUBSCRIBERS = matching
        log.info("Режим /more: только для chat_id=%s", target_chat_id)

    TELEGRAM_CHAT_ID = SUBSCRIBERS[0]["chat_id"] if SUBSCRIBERS else ""
    log.info("═══ Are.na Refs Bot%s ═══", " (DRY_RUN, без отправки)" if DRY_RUN else "")
    log.info("Подписчиков: %d", len(SUBSCRIBERS))

    # Исключения считаем по всем подписчикам, даже в режиме /more,
    # чтобы подборка одного человека не зависела от режима запуска.
    all_groups = _group_subscribers(all_subscribers)
    groups = _group_subscribers(SUBSCRIBERS)
    log.info("Групп с разными досками: %d", len(groups))

    report = {"delivered": 0, "unreachable": 0, "nothing_new": 0, "board_failed": 0, "errors": 0}
    for slugs, subs in groups:
        other_slugs = sorted({s for g_slugs, _ in all_groups if g_slugs != slugs for s in g_slugs} - set(slugs))
        try:
            run_for_group(slugs, subs, other_slugs, report)
        except Exception as e:
            log.error("Ошибка для группы %s: %s", ", ".join(slugs), e)
            report["errors"] += 1

    log.info("═══ Готово: доставлено %d, недоступны %d, без новых %d, доска не загрузилась %d · "
             "запросов к Are.na %d, отказов %d ═══",
             report["delivered"], report["unreachable"], report["nothing_new"], report["board_failed"],
             ARENA_STATS["requests"], ARENA_STATS["refused"])
    # Сломанный запуск должен быть красным, а не «success».
    if report["errors"]:
        raise SystemExit(f"Подборка сорвалась у групп: {report['errors']}")
    if report["board_failed"] and not report["delivered"]:
        raise SystemExit("Are.na не отдала ни одной доски")


if __name__ == "__main__":
    run()
