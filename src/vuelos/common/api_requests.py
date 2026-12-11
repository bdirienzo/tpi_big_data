import time
from dataclasses import dataclass
from typing import Optional

import requests

#ERRORES TRANSITORIOS : 429 = demasiados pedidos 
RETRYABLE_STATUS = {429, 500, 502, 503, 504}

#Resultado de un pedido: codigo, texto, error y cantidad de intentos
@dataclass
class FetchResult:
    status_code: Optional[int]   # None si nunca hubo respuesta (timeout, sin conexión)
    text: Optional[str]          # cuerpo de la última respuesta
    error: Optional[str]         # None si la respuesta fue HTTP 200
    attempts: int                # cuántos intentos se hicieron


def backoff_seconds(attempt, base=2.0, cap=60.0):
    """Espera exponencial: 1, 2, 4, 8... segundos, con un tope."""
    return min(cap, base ** attempt)


#Si la API dice cuanto esperar, lo lee
def parse_retry_after(value):
    """Lee el encabezado Retry-After (en segundos). Devuelve None si no es un número."""
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return None
    return seconds if seconds >= 0 else None


# fetch_with_retries: hace el pedido a la API con reintentos. La usan fetch_weather y fetch_holidays
def fetch_with_retries(get, url, params, timeout, max_retries, sleep=time.sleep):
    """
    Hace un GET con hasta max_retries reintentos.

    get   -> función con la firma de requests.get
    sleep -> función para esperar (los tests pasan una que no espera)
    """
    last = FetchResult(None, None, "Sin intentos", 0)

    for attempt in range(max_retries + 1):
        wait = backoff_seconds(attempt)
        try:
            response = get(url, params=params, timeout=timeout)
        except requests.RequestException as exc:
            # Timeout o problema de red: es transitorio, se reintenta
            last = FetchResult(None, None, f"{type(exc).__name__}: {exc}", attempt + 1)
        else:
            status = response.status_code
            if status == 200:
                return FetchResult(status, response.text, None, attempt + 1)
            last = FetchResult(status, response.text, f"HTTP {status}", attempt + 1)
            if status not in RETRYABLE_STATUS:
                return last  # error definitivo: reintentar no lo arregla
            retry_after = parse_retry_after(response.headers.get("Retry-After"))
            if retry_after is not None:
                wait = retry_after

        if attempt < max_retries:
            sleep(wait)

    return last