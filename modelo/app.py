import os
import sys
from datetime import timedelta
import locale

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from supabase import create_client

_DIR_SCRIPT = os.path.dirname(os.path.abspath(__file__))
_DIR_PROYECTO = os.path.join(_DIR_SCRIPT, "..")
if _DIR_PROYECTO not in sys.path:
    sys.path.insert(0, _DIR_PROYECTO)

from estilos import aplicar_estilos_globales
from data_cleaning import (
    FERIA_CASANARE,
    FERIA_CENTRAL,
    FERIA_SUBASTAR,
    filtrar_lotes_comerciales,
    normalizar_procedencia,
    normalizar_tipo_subasta,
)

# Intentar setear locale en español para nombres de meses (útil para la pestaña 3)
try:
    locale.setlocale(locale.LC_TIME, 'es_ES.UTF-8')
except Exception:
    pass

# ── CONFIGURACIÓN ────────────────────────────────────────────
st.set_page_config(
    page_title="Mercado Ganadero — Central Ganadera Medellín",
    page_icon="🐄",
    layout="wide",
    initial_sidebar_state="expanded"
)
aplicar_estilos_globales()

# ── CONFIG PLOTLY: sin zoom accidental, doble clic resetea ───
PLOTLY_CONFIG = {
    "scrollZoom": False,          # Evita zoom con scroll del mouse/trackpad
    "doubleClick": "reset+autosize",  # Doble clic vuelve a la vista completa
    "displayModeBar": False,      # Oculta iconos flotantes de cámara/zoom/pan
    "displaylogo": False,
}

# ── GLOSARIO DE TIPOS DE ANIMAL ───────────────────────────────
GLOSARIO_TIPOS = {
    "MC": "Macho Ceba — toro gordo listo para sacrificio",
    "ML": "Macho Levante — novillo joven en crecimiento",
    "TO": "Toro — macho adulto",
    "HV": "Hembra Vientre — vaca para cría o gestante",
    "HL": "Hembra Levante — novilla joven en crecimiento",
    "VE": "Vaca escotera / vaca para ceba — validar significado exacto por fuente",
    "VP": "Vaca parida — hembra con cría",
    "AT": "Añojo / Ternero — ternero menor de 1 año",
    "VH": "Vaca Horra — vaca sin cría y sin preñez",
    "T2": "Toro — semental reproductor adulto",
    "R":  "Reproductor — macho de alto valor genético",
}

# ── PALETA DE COLORES FIJOS ─────────────────────────────────
# Paleta categórica — un color único por tipo de animal.
# Anclada en la marca (verde #1B5E20 protagonista, morado #7B1FA2 acento).
COLORES = {
    "HV": "#1B5E20",   # Hembra Vientre — verde marca (protagonista)
    "HL": "#66BB6A",   # Hembra Levante — verde claro
    "MC": "#00695C",   # Macho Ceba — teal verdoso
    "ML": "#7B1FA2",   # Macho Levante — morado marca
    "TO": "#283593",   # Toro — índigo
    "VE": "#0277BD",   # Vaca escotera/ceba — azul
    "VP": "#C2185B",   # Vaca Parida — magenta
    "AT": "#EF6C00",   # Añojo/Ternero — naranja
    "VH": "#F9A825",   # Vaca Horra — ámbar
    "T2": "#00838F",   # Toro semental — cian
    "R":  "#5D4037",   # Reproductor — marrón tierra
}

COLOR_SEQUENCE = [
    "#1B5E20", "#7B1FA2", "#0277BD", "#EF6C00",
    "#66BB6A", "#C2185B", "#00838F", "#5D4037",
]

COLOR_ESCALA_VERDE = [
    [0.0, "#F1F8E9"],
    [0.5, "#66BB6A"],
    [1.0, "#1B5E20"],
]

COLORES_TENDENCIA = {
    "7 días": COLORES["ML"],
    "1 mes": COLORES["VE"],
    "3 meses": COLORES["HL"],
    "6 meses": COLORES["HV"],
}

# ── FUNCIÓN PARA ACTUALIZAR TEMPLATE PLOTLY SEGÚN TEMA ────────
import plotly.io as pio

def aplicar_tema_plotly(modo: str):
    """Registra la plantilla de Plotly según el modo de apariencia.

    Solo reconstruye el objeto Template cuando el modo cambia — evita recrearlo
    en cada render (lo que ocurría antes y costaba ~300ms por interacción).
    """
    clave = "ganadero_claro" if "Claro" in modo else "ganadero_oscuro"
    # Si ya está registrado como default, no hacer nada
    if pio.templates.default == clave:
        return

    color_fondo = "#FFFFFF"
    color_texto = "#212121"

    tmpl = go.layout.Template()
    tmpl.layout = go.Layout(
        font=dict(family="Inter, Google Sans, Roboto, sans-serif", color=color_texto, size=13),
        paper_bgcolor="#FFFFFF",
        plot_bgcolor=color_fondo,
        colorway=COLOR_SEQUENCE,
        title=dict(font=dict(size=16, color="#1A1F1B", family="Inter")),
        legend=dict(
            orientation="h",
            yanchor="bottom", y=1.02,
            xanchor="right", x=1,
            font=dict(size=11),
            bgcolor="rgba(0,0,0,0)",
        ),
        margin=dict(l=48, r=20, t=60, b=44),
        hovermode="x unified",
        hoverlabel=dict(
            bgcolor="#FFFFFF",
            bordercolor="#E5E8EB",
            font=dict(family="Inter", size=12, color="#1A1F1B"),
        ),
        xaxis=dict(
            showgrid=False,
            zeroline=False,
            linecolor="#E5E8EB",
            ticks="outside",
            tickcolor="#E5E8EB",
            tickfont=dict(color="#667085"),
        ),
        yaxis=dict(
            showgrid=True,
            gridcolor="#F0F2F4",
            gridwidth=1,
            zeroline=False,
            linecolor="rgba(0,0,0,0)",
            tickfont=dict(color="#667085"),
        ),
        dragmode=False,
    )
    pio.templates[clave] = tmpl
    pio.templates.default = clave


def normalizar_dataframe_dashboard(df: pd.DataFrame, feria: str) -> pd.DataFrame:
    if df.empty:
        return df

    df = df.copy()
    df["fecha_subasta"] = pd.to_datetime(df["fecha_subasta"], errors="coerce")
    df["precio_final_kg"] = pd.to_numeric(df["precio_final_kg"], errors="coerce")
    df["peso_total_kg"] = pd.to_numeric(df["peso_total_kg"], errors="coerce")
    df["cantidad_animales"] = pd.to_numeric(df["cantidad_animales"], errors="coerce")

    if "tipo_subasta" not in df.columns:
        df["tipo_subasta"] = None

    df["tipo_subasta"] = df["tipo_subasta"].apply(lambda v: normalizar_tipo_subasta(v, feria))
    df["procedencia"] = df["procedencia"].apply(lambda v: normalizar_procedencia(v, feria))

    df = df.dropna(subset=["fecha_subasta", "precio_final_kg", "procedencia", "tipo_codigo"])
    df = filtrar_lotes_comerciales(df)

    if "precio_total_cop" not in df.columns and "peso_total_kg" in df.columns:
        df["precio_total_cop"] = df["peso_total_kg"] * df["precio_final_kg"]

    return df


def obtener_credenciales_supabase() -> tuple[str, str]:
    load_dotenv(os.path.join(_DIR_PROYECTO, ".env"))

    supabase_url = os.environ.get("SUPABASE_URL")
    supabase_key = os.environ.get("SUPABASE_KEY")

    if supabase_url and supabase_key:
        return supabase_url, supabase_key

    try:
        return st.secrets["SUPABASE_URL"], st.secrets["SUPABASE_KEY"]
    except Exception:
        st.error("❌ Faltan credenciales de Supabase en el entorno o en los secrets.")
        st.stop()


def cargar_tabla_supabase(
    tabla: str,
    columnas: str,
    order_col: str,
    price_col: str = "precio_final_kg",
    desde: str | None = None,
    filtros: dict | None = None,
) -> pd.DataFrame:
    supabase_url, supabase_key = obtener_credenciales_supabase()

    try:
        supabase = create_client(supabase_url, supabase_key)
        todas_las_filas = []
        rango_inicio = 0
        rango_fin = 999

        while True:
            query = supabase.table(tabla).select(columnas)
            if price_col:
                query = query.gt(price_col, 0)
            if desde:
                query = query.gte(order_col, desde)
            if filtros:
                for col, valor in filtros.items():
                    query = query.eq(col, valor)
            respuesta = (
                query
                .order(order_col, desc=True)
                .range(rango_inicio, rango_fin)
                .execute()
            )
            data = respuesta.data

            if not data:
                break

            todas_las_filas.extend(data)

            if len(data) < 1000:
                break

            rango_inicio += 1000
            rango_fin += 1000

        return pd.DataFrame(todas_las_filas)
    except Exception as e:
        st.error(f"Error conectando a Supabase: {e}")
        return pd.DataFrame()

# ── CARGA DE DATOS ────────────────────────────────────────────
@st.cache_data(ttl=60 * 60 * 6, show_spinner=False)
def cargar_datos(desde: str | None = None) -> pd.DataFrame:
    """Carga datos de Central. `desde` recorta en el servidor para abrir más rápido."""
    columnas = "fecha_subasta,numero_boletin,tipo_subasta,tipo_codigo,cantidad_animales,peso_total_kg,precio_final_kg,procedencia"
    df = cargar_tabla_supabase("subastas", columnas, order_col="fecha_subasta", desde=desde)
    if df.empty:
        return pd.DataFrame()

    return normalizar_dataframe_dashboard(df, feria=FERIA_CENTRAL)


@st.cache_data(ttl=60 * 60 * 6, show_spinner=False)
def cargar_datos_casanare(desde: str | None = None) -> pd.DataFrame:
    """Carga datos de subastas_casanare y los normaliza al esquema del dashboard."""
    columnas = (
        "fecha_subasta,numero_pdf,tipo_subasta,sexo_codigo,"
        "cantidad_animales,peso_total_kg,precio_final_kg,procedencia"
    )
    df = cargar_tabla_supabase("subastas_casanare", columnas, order_col="fecha_subasta", desde=desde)
    if df.empty:
        return pd.DataFrame()

    df = df.rename(columns={"sexo_codigo": "tipo_codigo", "numero_pdf": "numero_boletin"})

    return normalizar_dataframe_dashboard(df, feria=FERIA_CASANARE)


@st.cache_data(ttl=60 * 60 * 6, show_spinner=False)
def cargar_datos_subastar(desde: str | None = None) -> pd.DataFrame:
    """Carga precios agregados de Subastar y los adapta al esquema visual del dashboard.

    Subastar no trae lotes individuales sino resumen por sede/evento/clasificación/tipo.
    Para reutilizar las vistas actuales se mapea:
    - fecha_evento -> fecha_subasta
    - evento_id -> numero_boletin
    - clasificacion -> tipo_subasta
    - precio_promedio_kg -> precio_final_kg
    - sede -> procedencia (funciona como filtro de plaza/sede)
    """
    columnas = (
        "sede,anio,evento_id,fecha_evento,clasificacion,tipo_codigo,edad,"
        "cantidad_animales,precio_max_kg,precio_min_kg,precio_promedio_kg,"
        "peso_promedio_kg,valor_promedio_animal,url_fuente"
    )
    df = cargar_tabla_supabase(
        "subastar_precios_resumen",
        columnas,
        order_col="fecha_evento",
        price_col="precio_promedio_kg",
        desde=desde,
        filtros={"fuente": "subastar"},
    )
    if df.empty:
        return pd.DataFrame()

    df = df.rename(
        columns={
            "fecha_evento": "fecha_subasta",
            "evento_id": "numero_boletin",
            "clasificacion": "tipo_subasta",
            "precio_promedio_kg": "precio_final_kg",
            "sede": "procedencia",
        }
    )
    df["peso_total_kg"] = pd.to_numeric(df["peso_promedio_kg"], errors="coerce") * pd.to_numeric(
        df["cantidad_animales"], errors="coerce"
    )
    df["precio_total_cop"] = pd.to_numeric(df["valor_promedio_animal"], errors="coerce") * pd.to_numeric(
        df["cantidad_animales"], errors="coerce"
    )
    df["procedencia"] = df["procedencia"].astype(str).str.title()
    df["granularidad"] = "Resumen agregado por categoría"

    return normalizar_dataframe_dashboard(df, feria=FERIA_SUBASTAR)

# ── FUNCIONES DE GRÁFICAS (del SKILL) ─────────────────────────
def _figura_vacia(titulo: str) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(title=titulo, annotations=[dict(text="Sin datos para estos filtros", showarrow=False, font=dict(size=14, color="#667085"))])
    return fig


def grafica_serie_tiempo(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _figura_vacia("Precio histórico promedio por tipo de animal")
    df_agrupado = (
        df.groupby(["fecha_subasta", "tipo_codigo"])["precio_final_kg"]
        .mean()
        .reset_index()
    )
    fig = px.line(
        df_agrupado,
        x="fecha_subasta",
        y="precio_final_kg",
        color="tipo_codigo",
        color_discrete_map=COLORES,
        title="Precio histórico promedio por tipo de animal",
        labels={
            "fecha_subasta": "Fecha",
            "precio_final_kg": "Precio promedio (COP/kg)",
            "tipo_codigo": "Tipo"
        }
    )
    fig.update_traces(
        mode="lines+markers",
        marker=dict(size=5),
        line=dict(width=2.5),
        hovertemplate="<b>%{x}</b><br>Precio: $%{y:,.0f} COP/kg<extra></extra>"
    )
    fig.update_xaxes(rangeslider_visible=False, title="Fecha")
    fig.update_yaxes(title="Precio promedio (COP/kg)", tickprefix="$", tickformat="~s")
    return fig

def grafica_barras_municipio(df: pd.DataFrame, top_n: int = 15) -> go.Figure:
    if df.empty:
        return _figura_vacia(f"Top {top_n} municipios por precio promedio")
    df_mun = (
        df.groupby("procedencia")["precio_final_kg"]
        .mean()
        .nlargest(top_n)
        .reset_index()
        .sort_values("precio_final_kg")
    )
    fig = px.bar(
        df_mun,
        x="precio_final_kg",
        y="procedencia",
        orientation="h",
        title=f"Top {top_n} municipios por precio promedio",
        labels={"precio_final_kg": "Precio promedio (COP/kg)", "procedencia": "Municipio"},
    )
    max_precio = df_mun["precio_final_kg"].max()
    colores_barras = ["#1B5E20" if precio == max_precio else "#66BB6A" for precio in df_mun["precio_final_kg"]]
    fig.update_traces(
        marker_color=colores_barras,
        texttemplate="$%{x:,.0f}",
        textposition="outside",
        cliponaxis=False,
        hovertemplate="<b>%{y}</b><br>Precio: $%{x:,.0f} COP/kg<extra></extra>",
    )
    fig.update_xaxes(title="Precio promedio (COP/kg)", tickprefix="$", tickformat="~s")
    fig.update_yaxes(title="")
    fig.update_layout(showlegend=False, margin=dict(r=72))
    return fig

def grafica_volumen_semanal(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _figura_vacia("Volumen transado por semana")
    # assign() evita df.copy() — no muta el df original y es más rápido
    df_temp = df.assign(
        semana=pd.to_datetime(df["fecha_subasta"]).dt.to_period("W").dt.start_time
    )
    df_vol = (
        df_temp.groupby("semana")["precio_total_cop"]
        .sum()
        .div(1_000_000)
        .reset_index()
    )
    fig = px.bar(
        df_vol,
        x="semana",
        y="precio_total_cop",
        title="Volumen transado por semana",
        labels={"semana": "Semana", "precio_total_cop": "Millones COP"},
        color_discrete_sequence=[COLORES["HV"]]
    )
    fig.update_traces(hovertemplate="<b>%{x}</b><br>Total: $%{y:,.1f}M COP<extra></extra>")
    fig.update_xaxes(title="Semana")
    fig.update_yaxes(title="Millones COP")
    return fig

def grafica_estacionalidad(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _figura_vacia("Estacionalidad — Precio promedio por mes y tipo")
    # Mapeo manual para forzar meses en español por si el server (Streamlit Cloud) está en inglés
    meses_es = {1:"Ene", 2:"Feb", 3:"Mar", 4:"Abr", 5:"May", 6:"Jun",
                7:"Jul", 8:"Ago", 9:"Sep", 10:"Oct", 11:"Nov", 12:"Dic"}

    # assign() en cadena — evita df.copy() + mutación
    mes_num = pd.to_datetime(df["fecha_subasta"]).dt.month
    df_temp = df.assign(mes_num=mes_num, mes_nombre=mes_num.map(meses_es))
    
    df_heat = (
        df_temp.groupby(["mes_nombre", "tipo_codigo"])["precio_final_kg"]
        .mean()
        .reset_index()
        .pivot(index="tipo_codigo", columns="mes_nombre", values="precio_final_kg")
    )
    
    # Ordenar los meses lógicamente
    meses_orden = ["Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]
    columnas_validas = [m for m in meses_orden if m in df_heat.columns]
    df_heat = df_heat[columnas_validas]
    
    fig = px.imshow(
        df_heat,
        color_continuous_scale=COLOR_ESCALA_VERDE,
        aspect="auto",
        title="Estacionalidad — Precio promedio por mes y tipo",
        labels=dict(color="COP/kg", x="Mes", y="Tipo")
    )
    # Formato de texto del heatmap a COP/kg aproximado
    fig.update_coloraxes(showscale=True)
    fig.update_traces(texttemplate="$%{z:.2s}")
    return fig

@st.cache_data(show_spinner=False)
def _cargar_logo(logo_path: str):
    """Carga el logo una sola vez y lo cachea — evita I/O de disco en cada render."""
    try:
        from PIL import Image
        return Image.open(logo_path)
    except Exception:
        return None


# ── SIDEBAR CON FILTROS GLOBALES ──────────────────────────────
def sidebar_filtros(df: pd.DataFrame) -> tuple[pd.DataFrame, str]:
    logo_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "assets", "logo.webp")
    if os.path.exists(logo_path):
        col1, col2, col3 = st.sidebar.columns([1, 6, 1])
        img = _cargar_logo(logo_path)
        if img is not None:
            col2.image(img, use_column_width=True)
        else:
            col2.image(logo_path, use_column_width=True)
            
    st.sidebar.markdown(
        "<h2 style='color:#1B5E20; text-align:center;'>Filtros</h2>", 
        unsafe_allow_html=True
    )
    
    # Botón Modo Claro / Oscuro — "Claro" es el default (más profesional)
    modo_color = st.sidebar.radio("Apariencia", ["Claro", "Oscuro"])
    
    if df.empty:
        return df, modo_color

    # 1. Rango de fechas — atajos rápidos + ajuste manual opcional
    fecha_max = df["fecha_subasta"].max().date()
    fecha_min = df["fecha_subasta"].min().date()

    # ── Atajos de período ──
    st.sidebar.markdown(
        "<p style='font-size:0.82rem; color:#555; margin-bottom:2px;'>📅 <strong>Período</strong></p>",
        unsafe_allow_html=True,
    )
    PERIODOS = {
        "Último mes":       30,
        "Últimos 3 meses":  90,
        "Últimos 6 meses":  180,
        "Último año":       365,
        "Todo el histórico": None,
    }
    periodo_sel = st.sidebar.radio(
        "Período",
        list(PERIODOS.keys()),
        index=3,          # "Último año" por defecto
        label_visibility="collapsed",
    )

    dias = PERIODOS[periodo_sel]
    if dias is None:
        fecha_inicio_auto = fecha_min
    else:
        fecha_inicio_auto = max(fecha_min, fecha_max - timedelta(days=dias))

    # ── Ajuste manual fino (colapsado por defecto) ──
    with st.sidebar.expander("🗓️ Ajuste manual de fechas", expanded=False):
        fechas = st.date_input(
            "Rango exacto",
            value=(fecha_inicio_auto, fecha_max),
            min_value=fecha_min,
            max_value=fecha_max,
            label_visibility="collapsed",
        )
    # Si el expander no fue modificado usa el rango del atajo
    if not isinstance(fechas, (list, tuple)) or len(fechas) != 2:
        fechas = (fecha_inicio_auto, fecha_max)
    else:
        # Si el usuario dejó ambas fechas en el valor automático, usar el atajo
        if fechas[0] == fecha_inicio_auto and fechas[1] == fecha_max:
            fechas = (fecha_inicio_auto, fecha_max)

    # 2. Tipo de subasta
    tipos_subasta_disponibles = sorted(df["tipo_subasta"].dropna().unique().tolist())
    resumen_tipo_subasta = (
        df.groupby("tipo_subasta")
        .agg(
            lotes=("tipo_subasta", "size"),
            subastas=("numero_boletin", "nunique"),
        )
        .to_dict("index")
    )

    if "Tradicional" in tipos_subasta_disponibles:
        tipos_subasta = ["Tradicional", "Todos"] + [t for t in tipos_subasta_disponibles if t != "Tradicional"]
        indice_default_tipo = 0
    else:
        tipos_subasta = ["Todos"] + tipos_subasta_disponibles
        indice_default_tipo = 0

    def formatear_tipo_subasta(opcion: str) -> str:
        if opcion == "Todos":
            return "Todos"
        resumen = resumen_tipo_subasta.get(opcion)
        if not resumen:
            return opcion
        return f"{opcion} ({resumen['subastas']} subastas, {resumen['lotes']} lotes)"

    tipo_subasta = st.sidebar.selectbox(
        "🏷️ Tipo de Subasta",
        tipos_subasta,
        index=indice_default_tipo,
        format_func=formatear_tipo_subasta,
    )

    # 3. Tipo de animal (MC y ML por defecto)
    tipos_animal = sorted(df["tipo_codigo"].dropna().unique().tolist())
    defaults = [t for t in ["MC", "ML"] if t in tipos_animal]
    if not defaults:
        defaults = tipos_animal

    tipos_sel = st.sidebar.multiselect(
        "🐄 Tipo de Animal",
        tipos_animal,
        default=defaults
    )

    # Glosario de tipos — expandible para no saturar el sidebar
    with st.sidebar.expander("❓ ¿Qué significa cada tipo?"):
        for codigo, descripcion in GLOSARIO_TIPOS.items():
            if codigo in tipos_animal:
                st.markdown(f"**{codigo}** — {descripcion}")

    # 4. Municipio / sede
    municipios = ["Todos"] + sorted(df["procedencia"].dropna().unique().tolist())
    municipio = st.sidebar.selectbox("📍 Municipio / sede", municipios)

    # ── Aplicar filtros
    df_fil = df.copy()
    if len(fechas) == 2:
        df_fil = df_fil[
            (df_fil["fecha_subasta"].dt.date >= fechas[0]) &
            (df_fil["fecha_subasta"].dt.date <= fechas[1])
        ]
    if tipo_subasta != "Todos":
        df_fil = df_fil[df_fil["tipo_subasta"] == tipo_subasta]
    if tipos_sel:
        df_fil = df_fil[df_fil["tipo_codigo"].isin(tipos_sel)]
    if municipio != "Todos":
        df_fil = df_fil[df_fil["procedencia"] == municipio]

    st.sidebar.markdown("---")
    st.sidebar.caption("Tip: doble clic sobre una gráfica para volver a la vista completa.")
    # Indicador visual del período activo
    fecha_desde, fecha_hasta = fechas[0], fechas[1]
    st.sidebar.markdown(
        f"""
        <div style="background:#E8F5E9; border-left:3px solid #1B5E20; border-radius:5px;
                    padding:8px 10px; margin-bottom:8px; font-size:0.80rem; color:#1B5E20;">
        📅 <strong>Período activo</strong><br>
        Del <strong>{fecha_desde.strftime('%d/%m/%Y')}</strong>
        al <strong>{fecha_hasta.strftime('%d/%m/%Y')}</strong>
        </div>
        """,
        unsafe_allow_html=True,
    )
    st.sidebar.metric("Registros filtrados", f"{len(df_fil):,}")

    return df_fil, modo_color

# ── KPIs ──────────────────────────────────────────────────────
def mostrar_kpis(df: pd.DataFrame):
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric(
            "💰 Precio prom. kg",
            f"${df['precio_final_kg'].mean():,.0f}" if not df.empty else "$0",
        )
    with col2:
        st.metric(
            "📦 Lotes subastados",
            f"{len(df):,}",
        )
    with col3:
        # Tendencia: precio promedio último mes vs mes anterior
        if not df.empty:
            fecha_max = df["fecha_subasta"].max()
            fecha_corte = fecha_max - pd.Timedelta(days=30)
            fecha_corte2 = fecha_max - pd.Timedelta(days=60)
            precio_mes_actual = df[df["fecha_subasta"] > fecha_corte]["precio_final_kg"].mean()
            precio_mes_ant = df[
                (df["fecha_subasta"] > fecha_corte2) & (df["fecha_subasta"] <= fecha_corte)
            ]["precio_final_kg"].mean()
            if pd.notna(precio_mes_actual) and pd.notna(precio_mes_ant) and precio_mes_ant > 0:
                delta_pct = ((precio_mes_actual - precio_mes_ant) / precio_mes_ant) * 100
                st.metric(
                    "📈 Tendencia 1 mes",
                    f"${precio_mes_actual:,.0f}/kg",
                    delta=f"{delta_pct:+.1f}%",
                )
            else:
                st.metric("📈 Tendencia 1 mes", f"${precio_mes_actual:,.0f}/kg" if pd.notna(precio_mes_actual) else "N/D")
        else:
            st.metric("📈 Tendencia 1 mes", "N/D")
    with col4:
        total_cop = df['precio_total_cop'].sum() / 1_000_000 if not df.empty and 'precio_total_cop' in df else 0
        st.metric(
            "💵 Total transado (Millones)",
            f"${total_cop:,.1f}M",
        )

# ── CAJA DE AYUDA (superficie neutra con acento de marca) ─────
def info_box(texto: str):
    """Renderiza una caja informativa legible, sin bloques morados grandes."""
    st.markdown(
        f"""
        <div style="
            background-color:#F7F8FA;
            border:1px solid #E5E8EB;
            border-left:4px solid #1B5E20;
            border-radius:10px;
            padding:12px 16px;
            margin:8px 0 14px 0;
            color:#1A1F1B;
            font-size:0.88rem;
            line-height:1.6;
        ">
        💡 {texto}
        </div>
        """,
        unsafe_allow_html=True,
    )

# ── ÚLTIMA SUBASTA ────────────────────────────────────────────
def tab_ultima_subasta(df: pd.DataFrame):
    """Análisis detallado de la última sesión de subasta disponible."""
    if df.empty:
        st.warning("No hay datos para mostrar.")
        return

    fecha_ultima = df["fecha_subasta"].max()
    df_sub = df[df["fecha_subasta"] == fecha_ultima].copy()

    if df_sub.empty:
        st.warning("⚠️ La última subasta no tiene datos en el rango filtrado. Amplía el rango de fechas.")
        return

    st.markdown(
        f"<h3 style='color:#1B5E20;'>📋 Subasta del {fecha_ultima.strftime('%d %b %Y')}</h3>",
        unsafe_allow_html=True
    )
    st.caption(f"{len(df_sub):,} lotes · {df_sub['cantidad_animales'].sum():,.0f} animales · Precio prom. ${df_sub['precio_final_kg'].mean():,.0f} COP/kg")
    st.divider()

    c1, c2 = st.columns(2)

    # Gráfica 1: Animales por categoría
    with c1:
        df_cat = df_sub.groupby("tipo_codigo")["cantidad_animales"].sum().reset_index().sort_values("cantidad_animales", ascending=True)
        fig1 = px.bar(
            df_cat, x="cantidad_animales", y="tipo_codigo", orientation="h",
            title="Animales vendidos por categoría",
            labels={"cantidad_animales": "Animales", "tipo_codigo": "Tipo"},
            color="tipo_codigo", color_discrete_map=COLORES,
        )
        fig1.update_coloraxes(showscale=False)
        fig1.update_traces(hovertemplate="<b>%{y}</b><br>Animales: %{x:,}<extra></extra>")
        st.plotly_chart(fig1, use_container_width=True, config=PLOTLY_CONFIG)
        info_box("<strong>Animales por categoría:</strong> Total de cabezas subastadas por tipo en esta sesión. Muestra qué clase de ganado dominó la oferta del día.")

    # Gráfica 2: Precio por orden de lote
    with c2:
        df_lote = df_sub.sort_values("numero_boletin").reset_index(drop=True)
        df_lote["orden"] = range(1, len(df_lote) + 1)
        fig2 = px.line(
            df_lote, x="orden", y="precio_final_kg",
            color="tipo_codigo", color_discrete_map=COLORES,
            title="Evolución del precio durante la subasta",
            labels={"orden": "Orden del lote", "precio_final_kg": "Precio (COP/kg)", "tipo_codigo": "Tipo"},
        )
        fig2.update_traces(mode="lines+markers", marker=dict(size=5), line=dict(width=2.5))
        fig2.update_traces(hovertemplate="<b>Lote %{x}</b><br>Precio: $%{y:,.0f} COP/kg<extra></extra>")
        fig2.update_yaxes(tickprefix="$", tickformat="~s")
        st.plotly_chart(fig2, use_container_width=True, config=PLOTLY_CONFIG)
        info_box("<strong>Precio por orden de lote:</strong> Muestra si el precio subió o bajó a medida que avanzó la subasta. Una pendiente positiva indica que el mercado 'se calentó'; negativa, que la oferta superó la demanda hacia el final.")

    c3, c4 = st.columns(2)

    # Gráfica 3: Precio vs cantidad de animales
    with c3:
        fig3 = px.scatter(
            df_sub, x="cantidad_animales", y="precio_final_kg",
            color="tipo_codigo", color_discrete_map=COLORES,
            title="Precio vs cantidad de animales por lote",
            labels={"cantidad_animales": "Animales en el lote", "precio_final_kg": "Precio (COP/kg)", "tipo_codigo": "Tipo"},
            opacity=0.8,
        )
        fig3.update_traces(hovertemplate="<b>%{x} animales</b><br>Precio: $%{y:,.0f} COP/kg<extra></extra>")
        st.plotly_chart(fig3, use_container_width=True, config=PLOTLY_CONFIG)
        info_box("<strong>Precio vs cantidad:</strong> ¿Los lotes grandes se pagan mejor? Si la línea de tendencia sube, lotes más numerosos cotizan más alto (posible efecto de economía de escala). Si baja, hay descuento por volumen.")

    # Gráfica 4: Precio vs peso promedio por animal
    with c4:
        # assign() para no mutar df_sub que se comparte entre gráficas de esta tab
        df_sub = df_sub.assign(
            peso_promedio=df_sub["peso_total_kg"] / df_sub["cantidad_animales"].replace(0, pd.NA)
        ).dropna(subset=["peso_promedio"])
        fig4 = px.scatter(
            df_sub, x="peso_promedio", y="precio_final_kg",
            color="tipo_codigo", color_discrete_map=COLORES,
            title="Precio vs peso promedio por animal",
            labels={"peso_promedio": "Peso prom. por animal (kg)", "precio_final_kg": "Precio (COP/kg)", "tipo_codigo": "Tipo"},
            opacity=0.8,
        )
        fig4.update_traces(hovertemplate="<b>%{x:.0f} kg/animal</b><br>Precio: $%{y:,.0f} COP/kg<extra></extra>")
        st.plotly_chart(fig4, use_container_width=True, config=PLOTLY_CONFIG)
        info_box("<strong>Precio vs peso promedio:</strong> ¿Los animales más pesados valen más por kilo? Una correlación positiva indica que el mercado premia el gordeo. Compara por tipo para ver diferencias entre categorías.")


# ── TENDENCIAS ────────────────────────────────────────────────
def calcular_tendencia(df: pd.DataFrame, dias: int) -> tuple[float, float, float]:
    """Precio promedio en los últimos `dias` días vs los `dias` anteriores.
    Retorna (precio_periodo, precio_anterior, pct_cambio)."""
    if df.empty:
        return 0.0, 0.0, 0.0
    fecha_max = df["fecha_subasta"].max()
    fecha_inicio = fecha_max - pd.Timedelta(days=dias)
    fecha_inicio2 = fecha_max - pd.Timedelta(days=dias * 2)
    precio_actual = df[df["fecha_subasta"] > fecha_inicio]["precio_final_kg"].mean()
    precio_ant = df[
        (df["fecha_subasta"] > fecha_inicio2) & (df["fecha_subasta"] <= fecha_inicio)
    ]["precio_final_kg"].mean()
    if pd.isna(precio_actual): precio_actual = 0.0
    if pd.isna(precio_ant): precio_ant = 0.0
    pct = ((precio_actual - precio_ant) / precio_ant * 100) if precio_ant > 0 else 0.0
    return precio_actual, precio_ant, pct


def tab_tendencias(df: pd.DataFrame):
    """Evolución del precio en ventanas de 7, 30, 90 y 180 días."""
    if df.empty:
        st.warning("No hay datos para mostrar.")
        return

    ventanas = [
        (7,  "7 días"),
        (30, "1 mes"),
        (90, "3 meses"),
        (180, "6 meses"),
    ]

    # Métricas delta en fila
    st.markdown("<h4 style='color:#1B5E20; margin-bottom:4px;'>Variación del precio promedio</h4>", unsafe_allow_html=True)
    cols = st.columns(4)
    for col, (dias, etiqueta) in zip(cols, ventanas):
        precio_act, precio_ant, pct = calcular_tendencia(df, dias)
        with col:
            if precio_ant > 0:
                st.metric(
                    f"📅 Últ. {etiqueta}",
                    f"${precio_act:,.0f}/kg",
                    delta=f"{pct:+.1f}%",
                )
            else:
                st.metric(f"📅 Últ. {etiqueta}", f"${precio_act:,.0f}/kg", delta="Sin dato prev.")

    st.divider()

    # Gráfica de líneas: precio diario para cada ventana de tiempo
    fecha_max = df["fecha_subasta"].max()
    frames = []
    for dias, etiqueta in ventanas:
        fecha_inicio = fecha_max - pd.Timedelta(days=dias)
        df_v = (
            df[df["fecha_subasta"] > fecha_inicio]
            .groupby("fecha_subasta")["precio_final_kg"]
            .mean()
            .reset_index()
        )
        df_v["ventana"] = etiqueta
        frames.append(df_v)

    df_plot = pd.concat(frames, ignore_index=True)
    fig = px.line(
        df_plot, x="fecha_subasta", y="precio_final_kg", color="ventana",
        title="Evolución del precio promedio por ventana de tiempo",
        labels={"fecha_subasta": "Fecha", "precio_final_kg": "Precio prom. (COP/kg)", "ventana": "Período"},
        color_discrete_map=COLORES_TENDENCIA,
    )
    fig.update_traces(mode="lines+markers", marker=dict(size=5), line=dict(width=2.5))
    fig.update_traces(hovertemplate="<b>%{x}</b><br>$%{y:,.0f} COP/kg<extra></extra>")
    fig.update_xaxes(rangeslider_visible=False)
    fig.update_yaxes(tickprefix="$", tickformat="~s")
    st.plotly_chart(fig, use_container_width=True, config=PLOTLY_CONFIG)
    info_box(
        "<strong>Tendencias de precio:</strong> Cada línea muestra el precio promedio diario para una ventana de tiempo. "
        "Comparar las 4 ventanas permite ver si la tendencia reciente (7 días) es una corrección puntual o si sigue el "
        "movimiento estructural de los últimos 6 meses. Aplica los filtros de <em>Tipo de Animal</em> en el sidebar para "
        "ver la tendencia de una categoría específica."
    )


# ── CONTACTO / FEEDBACK ───────────────────────────────────────
def tab_contacto():
    """Formulario de contacto y feedback — guarda en Supabase tabla `feedback`."""

    CALIFICACIONES = {
        "\u2b50 1 \u2014 Necesita mucha mejora": 1,
        "\u2b50\u2b50 2 \u2014 Regular": 2,
        "\u2b50\u2b50\u2b50 3 \u2014 Bueno": 3,
        "\u2b50\u2b50\u2b50\u2b50 4 \u2014 Muy bueno": 4,
        "\u2b50\u2b50\u2b50\u2b50\u2b50 5 \u2014 Excelente": 5,
    }
    TIPOS_USUARIO = [
        "Ganadero / Productor",
        "Comerciante / Comisionista",
        "Analista / Investigador",
        "Veterinario / Profesional del sector",
        "Estudiante",
        "Otro",
    ]

    col_form, col_info = st.columns([3, 2])

    with col_form:
        with st.form("form_feedback", clear_on_submit=True):
            nombre    = st.text_input("\U0001f464 Nombre (opcional)")
            email     = st.text_input("\U0001f4e7 Correo electr\u00f3nico (opcional)")
            tipo      = st.selectbox("\U0001f3f7\ufe0f \u00bfC\u00f3mo describes tu perfil?", TIPOS_USUARIO)
            cal_label = st.selectbox("\u2b50 Calificaci\u00f3n del dashboard", list(CALIFICACIONES.keys()), index=3)
            mensaje   = st.text_area(
                "\U0001f4ac Comentario o sugerencia",
                placeholder="\u00bfQu\u00e9 funciona bien? \u00bfQu\u00e9 mejorar\u00edas? \u00bfQu\u00e9 dato te falta?",
                height=130,
            )
            enviado = st.form_submit_button("Enviar feedback \u2192", use_container_width=True)

        if enviado:
            if not mensaje.strip():
                st.warning("Por favor escribe un comentario antes de enviar.")
            else:
                try:
                    load_dotenv()
                    supa_url = os.environ.get("SUPABASE_URL") or st.secrets.get("SUPABASE_URL", "")
                    supa_key = os.environ.get("SUPABASE_KEY") or st.secrets.get("SUPABASE_KEY", "")
                    supabase_fb = create_client(supa_url, supa_key)
                    supabase_fb.table("feedback").insert({
                        "nombre":       nombre.strip() or None,
                        "email":        email.strip()  or None,
                        "tipo_usuario": tipo,
                        "calificacion": CALIFICACIONES[cal_label],
                        "mensaje":      mensaje.strip(),
                    }).execute()
                    st.success("\u2705 \u00a1Gracias por tu feedback! Lo tendremos muy en cuenta.")
                    st.balloons()
                except Exception as e:
                    st.error(f"\u274c No se pudo guardar el feedback: {e}")

    with col_info:
        st.markdown(
            """
            <div style="background:#F7F8FA; border:1px solid #E5E8EB; border-left:4px solid #1B5E20; border-radius:10px;
                        padding:16px; margin-top:8px; font-size:0.88rem; color:#1A1F1B; line-height:1.7;">
            <strong>\u00bfPor qu\u00e9 compartir tu correo?</strong><br><br>
            Si nos dejas tu email te avisaremos de:<br>
            \U0001f4ca Nuevos an\u00e1lisis de mercado<br>
            \U0001f514 Alertas de precio por categor\u00eda<br>
            \U0001f6e0\ufe0f Nuevas funciones del dashboard<br>
            \U0001f4bc Servicios de inteligencia ganadera<br><br>
            <em>No compartimos tu informaci\u00f3n con terceros.</em>
            </div>
            """,
            unsafe_allow_html=True,
        )


# ── MAIN ──────────────────────────────────────────────────────
def main():
    # Clear readiness first on every rerun, including loading and empty results.
    readiness = st.empty()
    readiness.empty()
    feria_sel = st.sidebar.selectbox(
        "🏠 Feria",
        ["Central Ganadera", "Casanare", FERIA_SUBASTAR],
        index=0,
    )

    cargadores = {
        "Central Ganadera": cargar_datos,
        "Casanare": cargar_datos_casanare,
        FERIA_SUBASTAR: cargar_datos_subastar,
    }
    cargador = cargadores[feria_sel]

    # Cargar datos
    with st.spinner(f"Conectando con Supabase y descargando históricos de {feria_sel}..."):
        df = cargador()

    if df.empty:
        st.warning(f"⚠️ No se encontraron datos para {feria_sel} en Supabase o no hay conexión.")
        return

    # Sidebar
    df_filtrado, modo_color = sidebar_filtros(df)

    # 1. Aplicar la plantilla Plotly basado en la selección del radio
    aplicar_tema_plotly(modo_color)
    
    # Header
    st.markdown(
        "<h1 style='color:#1B5E20; font-family:Google Sans,sans-serif; margin-bottom: 0;'>"
        f"🐄 Mercado Ganadero — {feria_sel}</h1>",
        unsafe_allow_html=True
    )
    
    color_subtitulo = "#212121" if modo_color == "Claro" else "#E0E0E0"
    subtitulos = {
        "Central Ganadera": "Inteligencia de precios y volumen de subastas en Antioquia",
        "Casanare": "Inteligencia de precios y volumen de subastas en Casanare",
        FERIA_SUBASTAR: "Precios públicos agregados de Subastar por sede, clasificación y tipo",
    }
    st.markdown(f"<p style='color:{color_subtitulo};'>{subtitulos.get(feria_sel, '')}</p>", unsafe_allow_html=True)
    if feria_sel == FERIA_SUBASTAR:
        st.caption("Fuente: datos públicos consultados desde Subastar; procesamiento y visualización por SubaDatos. Filas agregadas por categoría, no lotes individuales.")

    if df_filtrado.empty:
        st.warning("⚠️ No hay datos para los filtros seleccionados. Intenta ampliar el rango.")
        return

    # KPIs siempre visibles arriba
    mostrar_kpis(df_filtrado)
    st.divider()

    # CSS: tabs grandes + layout responsive móvil
    st.markdown(
        """
        <style>
        /* ── TABS: tamaño legible en desktop ── */
        [data-baseweb="tab"] button p {
            font-size: 1rem !important;
            font-weight: 600 !important;
        }
        [data-baseweb="tab"] button {
            padding-top: 10px !important;
            padding-bottom: 10px !important;
        }

        /* ── TABS: scroll horizontal en móvil ── */
        [data-baseweb="tab-list"] {
            overflow-x: auto !important;
            -webkit-overflow-scrolling: touch !important;
            flex-wrap: nowrap !important;
            scrollbar-width: none !important;
        }
        [data-baseweb="tab-list"]::-webkit-scrollbar { display: none; }

        /* ── RESPONSIVE MÓVIL (≤768px) ── */
        @media (max-width: 768px) {

            /* Columnas colapsan a ancho completo (apiladas verticalmente) */
            [data-testid="column"] {
                width: 100% !important;
                flex: 1 1 100% !important;
                min-width: 100% !important;
            }

            /* Tabs más compactos */
            [data-baseweb="tab"] button p {
                font-size: 0.80rem !important;
                font-weight: 600 !important;
            }
            [data-baseweb="tab"] button {
                padding: 6px 10px !important;
                white-space: nowrap !important;
            }

            /* Sidebar ocupa todo el ancho al abrirse */
            [data-testid="stSidebar"] {
                min-width: 280px !important;
                max-width: 100vw !important;
            }

            /* Gráficas: altura mínima para que no queden aplastadas */
            .js-plotly-plot {
                min-height: 300px !important;
            }

            /* KPIs: centrados y más grandes */
            [data-testid="metric-container"] {
                text-align: center !important;
            }
            [data-testid="metric-container"] > div {
                font-size: 1.1rem !important;
            }

            /* Header principal: tamaño legible */
            h1 { font-size: 1.4rem !important; }
            h3 { font-size: 1.1rem !important; }
        }
        </style>
        """,
        unsafe_allow_html=True,
    )

    # Aviso de navegación (solo visible en pantallas pequeñas via CSS)
    st.markdown(
        """
        <div class="mobile-nav-hint" style="
            background:#E8F5E9; border-left:4px solid #1B5E20;
            border-radius:6px; padding:10px 14px; margin-bottom:10px;
            font-size:0.88rem; color:#1B5E20; display:none;">
        👆 <strong>Desliza las pestañas</strong> para ver más opciones.
        &nbsp;·&nbsp; 👈 <strong>Abre el menú</strong> (esquina superior izquierda) para filtrar por fecha y tipo de animal.
        </div>
        <style>
        @media (max-width: 768px) { .mobile-nav-hint { display: block !important; } }
        </style>
        """,
        unsafe_allow_html=True,
    )
    tab1, tab2, tab3, tab4, tab5, tab6, tab7 = st.tabs([
        "📈 Precios",
        "🏷️ Última Subasta",
        "📊 Tendencias",
        "⚖️ Volumen",
        "🗺️ Municipios",
        "🔍 Detalle",
        "🤖 Predictor"
    ])

    # ── Tab 1: Precios
    with tab1:
        st.plotly_chart(grafica_serie_tiempo(df_filtrado), use_container_width=True, config=PLOTLY_CONFIG)
        info_box("<strong>Serie de precios:</strong> Muestra el precio promedio pactado (COP/kg) al que se cerraron los lotes para cada tipo de animal a lo largo del tiempo, ignorando el peso de cada lote. Útil para ubicar tendencias y comparar categorías.")

    # ── Tab 2: Última Subasta (NUEVA)
    with tab2:
        tab_ultima_subasta(df_filtrado)

    # ── Tab 3: Tendencias (NUEVA)
    with tab3:
        tab_tendencias(df_filtrado)

    # ── Tab 4: Volumen
    with tab4:
        col_vol1, col_vol2 = st.columns(2)
        with col_vol1:
            st.plotly_chart(grafica_volumen_semanal(df_filtrado), use_container_width=True, config=PLOTLY_CONFIG)
            info_box("<strong>Volumen semanal:</strong> Total de dinero (millones COP) movilizado cada semana en subastas. Barras altas indican temporadas de alta actividad; caídas abruptas pueden señalar factores externos como épocas de lluvia, festivos o menor oferta.")
        with col_vol2:
            st.plotly_chart(grafica_estacionalidad(df_filtrado), use_container_width=True, config=PLOTLY_CONFIG)
            info_box("<strong>Mapa de estacionalidad:</strong> Cada celda muestra el precio promedio COP/kg para ese tipo de animal ese mes. <span style='color:#66BB6A; font-weight:600;'>■ Verde claro = precio bajo/medio</span> · <span style='color:#1B5E20; font-weight:600;'>■ Verde oscuro = precio alto.</span> Identifica en qué meses cotiza mejor cada categoría.")

    # ── Tab 5: Municipios
    with tab5:
        st.plotly_chart(grafica_barras_municipio(df_filtrado), use_container_width=True, config=PLOTLY_CONFIG)
        info_box("<strong>Precio por municipio:</strong> Ranking de los municipios con mayor precio promedio por kg. Los municipios con precios más altos suelen aportar animales de ceba (MC) con mayor peso y mejor genética. Cruza con el filtro de <em>Tipo de Animal</em> en el sidebar para análisis más específico.")

    # ── Tab 6: Detalle
    with tab6:
        st.subheader("Base de datos filtrada")
        mostrar_df = df_filtrado[[
            "fecha_subasta", "numero_boletin", "tipo_subasta", "tipo_codigo",
            "cantidad_animales", "peso_total_kg", "precio_final_kg", "procedencia"
        ]].sort_values("fecha_subasta", ascending=False)
        st.dataframe(
            mostrar_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "fecha_subasta": st.column_config.DateColumn("Fecha"),
                "numero_boletin": "Evento / boletín",
                "tipo_codigo": "Animal",
                "tipo_subasta": "Subasta / clasificación",
                "cantidad_animales": st.column_config.NumberColumn("Animales", format="%d"),
                "peso_total_kg": st.column_config.NumberColumn("Peso Total (kg)", format="%.1f"),
                "precio_final_kg": st.column_config.NumberColumn("Precio (COP/kg)", format="$%d"),
                "procedencia": "Municipio / sede"
            }
        )
        info_box("<strong>Tabla de detalle:</strong> Cada fila corresponde al nivel de dato de la fuente seleccionada. En Central/Casanare son lotes; en Subastar son resúmenes agregados por sede, evento, clasificación y tipo. Usa los filtros del sidebar para reducir el conjunto.")

    # ── Tab 7: Predictor
    with tab7:
        st.header("🤖 Predictor de Precios (Próximamente)")
        st.info("Esta sección corresponde a la Fase 6 del proyecto. Aquí se integrará el modelo de Machine Learning (ej. Random Forest o LSTM) para predecir precios basándose en peso, procedencia y estacionalidad.")

    # ── Sección de feedback — al pie de la página principal ──────
    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        """
        <div style="background:#F1F8E9; border:1px solid #E5E8EB; border-left:4px solid #1B5E20;
                    border-radius:12px; padding:18px 22px; margin:12px 0 4px 0;">
          <h3 style="margin:0 0 4px 0; color:#1B5E20; font-weight:600;">¿Cómo podemos mejorar?</h3>
          <p style="margin:0; color:#5F6B62; font-size:0.95rem;">
            Tu opinión es clave. Déjanos un mensaje y, si quieres, tu correo para avisarte
            de nuevas funciones y análisis de mercado.
          </p>
        </div>
        """,
        unsafe_allow_html=True,
    )
    tab_contacto()

    # This view displays one selected source; use its actual filtered data cutoff.
    valid_dates = pd.to_datetime(df_filtrado["fecha_subasta"], errors="coerce")
    valid_rows = df_filtrado.loc[valid_dates.notna() & (df_filtrado["precio_final_kg"] > 0)]
    if not valid_rows.empty:
        cutoff = pd.to_datetime(valid_rows["fecha_subasta"]).max().date()
        st.caption(f"Corte de los datos mostrados ({feria_sel}): {cutoff.isoformat()}")
        readiness.markdown(
            f'<div id="subadatos-dashboard-ready" data-status="ready" '
            f'data-rows="{len(valid_rows)}" data-cutoff="{cutoff.isoformat()}"></div>',
            unsafe_allow_html=True,
        )

if __name__ == "__main__":
    main()
