#!/usr/bin/env python3
"""Stack UAM dashboards, v2. ES|QL based Lens panels (metric, gauge, xy, pie/donut/treemap/mosaic/waffle, tag cloud,
heat map, data table), maps on the logs-* data view, markdown guides per section and a description on every panel.
Every ES|QL query is executed against the local test cluster to validate it and to take the column types Lens needs."""
import json, os, shutil, uuid, ssl, base64, urllib.request, sys, time, http.client

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'packages', 'stack_uam', 'kibana')
PKG = 'stack_uam'
DV = 'logs-*'
NS = uuid.UUID('6f1b2c1e-0d7a-4c7e-9a7b-000000000003')
# Cluster used to validate the ES|QL queries: the elastic-package stack by default, or any cluster with Stack UAM data through
# UAM_ES (URL) and UAM_AUTH (full Authorization header value, e.g. "ApiKey ..."), for example the Cloud deployment.
ES = os.environ.get('UAM_ES', 'https://127.0.0.1:9200')
ctx = ssl._create_unverified_context()
AUTH_HEADER = os.environ.get('UAM_AUTH') or 'Basic ' + base64.b64encode(b'elastic:changeme').decode()

ACT, SEARCH, SLOW, REQ = ('logs-stack_uam.kibana_activity*', 'logs-stack_uam.search_requests*', 'logs-stack_uam.slow_searches*', 'logs-stack_uam.requests*')
DS = {ACT: 'stack_uam.kibana_activity', SEARCH: 'stack_uam.search_requests', SLOW: 'stack_uam.slow_searches', REQ: 'stack_uam.requests'}
# Lookup index (exact name: LOOKUP JOIN does not take patterns) produced by the kibana_resources transform.
RES_INDEX = 'logs-stack_uam.kibana_resources-1'
LOOKUP = f'LOOKUP JOIN {RES_INDEX} ON kibana.saved_object.id'
NODE_INDEX = 'logs-stack_uam.node_tiers-1'
# Tier of a slow log line: from the index name (searchable snapshots) first, else from the roles of the node that ran the shard phase.
TIER = f'LOOKUP JOIN {NODE_INDEX} ON elasticsearch.node.id | EVAL tier = COALESCE(stack_uam.search.tier, stack_uam.node.tier, "unknown")'
TIER_ORDER = 'EVAL tier_order = CASE(tier == "hot", 1, tier == "warm", 2, tier == "cold", 3, tier == "frozen", 4, 5)'
TIME = 'WHERE @timestamp >= ?_tstart AND @timestamp <= ?_tend'
BUCKET = 'BUCKET(@timestamp, 50, ?_tstart, ?_tend)'
LENS_TYPES = {'long': 'number', 'integer': 'number', 'double': 'number', 'float': 'number', 'unsigned_long': 'number', 'keyword': 'string', 'text': 'string',
              'date': 'date', 'boolean': 'boolean', 'ip': 'ip', 'version': 'string', 'null': 'string'}
FMT_DURATION_MS = {'id': 'duration', 'params': {'decimals': 0, 'fromUnit': 'milliseconds', 'toUnit': 'humanizePrecise', 'compact': True}}
FMT_NUMBER = {'id': 'number', 'params': {'decimals': 0, 'compact': True}}
FMT_DURATION_FINE = {'id': 'duration', 'params': {'decimals': 2, 'fromUnit': 'milliseconds', 'toUnit': 'humanizePrecise', 'compact': True}}
FMT_DEC1 = {'id': 'number', 'params': {'decimals': 1}}
FMT_PCT = {'id': 'percent', 'params': {'decimals': 1}}

# Colours: Elastic brand palette (brand.elastic.co)
E_INK, E_DARKBLUE, E_BLUE, E_LIGHTBLUE, E_TEAL, E_MINT, E_PINK, E_YELLOW, E_ORANGE, E_GREEN = '#343741', '#20377D', '#0077CC', '#1BA9F5', '#00BFB3', '#7DE2D1', '#F04E98', '#FEC514', '#FF957D', '#93C90E'
BLUE, TEAL, PINK, YELLOW, RED, GREEN, PURPLE, GREY = E_BLUE, E_TEAL, E_PINK, E_YELLOW, E_PINK, E_TEAL, E_DARKBLUE, E_INK
BRAND_PALETTE = 'elastic_brand_2023'   # Kibana categorical palette built from the brand colours
KPI_COLORS = [E_DARKBLUE, E_BLUE, E_TEAL, E_LIGHTBLUE, E_MINT, E_YELLOW, E_ORANGE]
RAMP_BLUE = ['#EAF3FB', '#B3D6F0', '#66ADE0', '#0077CC', '#20377D']
RAMP_TEAL = ['#E6F9F7', '#B0ECE6', '#7DE2D1', '#00BFB3', '#0077CC']
RAMP_WARM = ['#FFF6DC', '#FEE38A', '#FEC514', '#FF957D', '#F04E98']
RAMP_RED = ['#FFEFEA', '#FFC9B8', '#FF957D', '#F04E98', '#A8275C']


def uid(*parts):
    return str(uuid.uuid5(NS, '/'.join(parts)))


# Column cache: every query is run once against a cluster to learn its result columns (names and types drive the Lens
# state). The answer only changes when the query or the mappings change, so it is cached next to this script; delete
# tools/.esql_cache.json (or set UAM_NO_CACHE=1) to validate everything against the cluster again.
CACHE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), '.esql_cache.json')
_cache = {} if os.environ.get('UAM_NO_CACHE') else (json.load(open(CACHE_FILE)) if os.path.exists(CACHE_FILE) else {})
_conn = None


def _post_query(body):
    """POST /_query over one kept-alive connection (a new TLS handshake per panel is what makes a slow link unusable)."""
    global _conn
    host = ES.split('://', 1)[1].rstrip('/')
    if _conn is None:
        _conn = http.client.HTTPSConnection(host, timeout=60, context=ctx) if ES.startswith('https') else http.client.HTTPConnection(host, timeout=60)
    _conn.request('POST', '/_query', body=json.dumps(body).encode(), headers={'Content-Type': 'application/json', 'Authorization': AUTH_HEADER})
    resp = _conn.getresponse(); data = resp.read()
    if resp.status >= 400:
        _conn.close(); _conn = None
        raise urllib.error.HTTPError(ES + '/_query', resp.status, data.decode()[:1500], resp.headers, None)
    return json.loads(data)


def run_esql(q):
    global _conn
    if q in _cache: return {'columns': _cache[q]}
    body = {'query': q, 'params': [{'_tstart': '2026-10-01T00:00:00Z'}, {'_tend': '2026-12-01T00:00:00Z'}]}
    for attempt in range(5):
        try:
            res = _post_query(body)
            _cache[q] = res['columns']
            json.dump(_cache, open(CACHE_FILE, 'w'))
            return res
        except urllib.error.HTTPError as e:
            sys.exit(f'ES|QL error for:\n{q}\n{e.msg}')
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError, OSError) as e:
            # Transient (dropped connection, timeout): reconnect and retry; a failure must never leave the package without dashboards.
            if _conn is not None: _conn.close(); _conn = None
            if attempt == 4: sys.exit(f'ES unreachable after 5 attempts ({e}) for:\n{q}')
            time.sleep(2 * (attempt + 1))


def ramp_palette(colors, range_type='percent', rmin=0, rmax=100, continuity='above'):
    n = len(colors); step = (rmax - rmin) / n
    return {'type': 'palette', 'name': 'custom',
            'params': {'name': 'custom', 'steps': n, 'reverse': False, 'rangeType': range_type, 'rangeMin': rmin, 'rangeMax': rmax, 'progression': 'fixed',
                       'continuity': continuity, 'maxSteps': 5,
                       'colorStops': [{'color': c, 'stop': rmin + i * step} for i, c in enumerate(colors)],
                       'stops': [{'color': c, 'stop': rmin + (i + 1) * step} for i, c in enumerate(colors)]}}


def alert_palette(ok=E_MINT, bad=E_PINK, threshold=1):
    """Colour a metric ok below the threshold and bad from the threshold up."""
    return {'type': 'palette', 'name': 'custom',
            'params': {'name': 'custom', 'steps': 2, 'reverse': False, 'rangeType': 'number', 'rangeMin': 0, 'rangeMax': threshold * 2, 'progression': 'fixed',
                       'continuity': 'above', 'maxSteps': 5,
                       'colorStops': [{'color': ok, 'stop': 0}, {'color': bad, 'stop': threshold}],
                       'stops': [{'color': ok, 'stop': threshold}, {'color': bad, 'stop': threshold * 2}]}}


class Dash:
    def __init__(self, key, title, description, datasets, controls=()):
        self.key, self.title, self.description, self.datasets, self.controls = key, title, description, datasets, controls
        self.panels, self.refs, self.sections, self.kpi_n = [], [], [], 0

    # ------------------------------------------------------------------ generic ES|QL Lens panel
    def esql(self, name, grid, vis_type, index, query, visualization, formats=None, labels=None, title=None, desc='', hide_title=False):
        notime = query.startswith('NOTIME|')
        if notime:
            full = f'FROM {index} | {query[len("NOTIME|"):]}'
        else:
            full = f'FROM {index} | {TIME} | {query}' if '?_tstart' not in query else f'FROM {index} | {query}'
        res = run_esql(full)
        cols = [c['name'] for c in res['columns']]
        panel_index, layer_id, adhoc = uid(self.key, name), uid(self.key, name, 'layer'), uid(self.key, 'adhoc', index)
        columns = []
        for c in res['columns']:
            col = {'columnId': c['name'], 'fieldName': c['name'], 'meta': {'type': LENS_TYPES.get(c['type'], 'string'), 'esType': c['type']}}
            if labels and c['name'] in labels:
                col['label'] = labels[c['name']]; col['customLabel'] = True
            if formats and c['name'] in formats:
                col['params'] = {'format': formats[c['name']]}
            columns.append(col)
        attrs = {
            'title': title or name, 'description': desc, 'visualizationType': vis_type, 'type': 'lens', 'references': [],
            'state': {
                'visualization': visualization(layer_id, cols),
                'query': {'esql': full}, 'filters': [],
                'datasourceStates': {'textBased': {
                    'layers': {layer_id: dict({'index': adhoc, 'query': {'esql': full}, 'columns': columns}, **({} if notime else {'timeField': '@timestamp'}))},
                    'indexPatternRefs': [dict({'id': adhoc, 'title': index}, **({} if notime else {'timeField': '@timestamp'}))]}},
                'internalReferences': [{'type': 'index-pattern', 'id': adhoc, 'name': f'indexpattern-datasource-layer-{layer_id}'}],
                'adHocDataViews': {adhoc: dict({'id': adhoc, 'title': index, 'sourceFilters': [], 'fieldFormats': {},
                                                'runtimeFieldMap': {}, 'fieldAttrs': {}, 'allowNoIndex': True, 'name': index, 'allowHidden': False}, **({} if notime else {'timeFieldName': '@timestamp'}))},
            },
        }
        cfg = {'attributes': attrs, 'enhancements': {}}
        if desc: cfg['description'] = desc
        if hide_title: cfg['hidePanelTitles'] = True
        self.panels.append({'type': 'lens', 'gridData': dict(grid, i=panel_index), 'panelIndex': panel_index, 'title': title if title is not None else name,
                            'embeddableConfig': cfg})
        return cols

    # ------------------------------------------------------------------ chart helpers
    def metric(self, name, grid, index, query, color=None, fmt=None, label=None, icon=None, desc='', palette=None, secondary_label=None, secondary_fmt=None,
               breakdown=None, max_cols=3, subtitle=None, align='left'):
        """Query returns: value, optional secondary (or a breakdown column named by `breakdown`). color='none' keeps the theme background."""
        def vis(layer_id, cols):
            v = {'layerId': layer_id, 'layerType': 'data', 'metricAccessor': 'value', 'showBar': False, 'icon': icon or 'empty', 'iconAlign': 'left',
                 'valuesTextAlign': align, 'titlesTextAlign': align}
            if palette: v['palette'] = palette
            elif color != 'none': v['color'] = color or KPI_COLORS[self.kpi_n % len(KPI_COLORS)]
            if subtitle: v['subtitle'] = subtitle
            if breakdown and breakdown in cols: v['breakdownByAccessor'] = breakdown; v['maxCols'] = max_cols
            elif 'secondary' in cols: v['secondaryMetricAccessor'] = 'secondary'
            return v
        labels = {'value': label or name}
        if secondary_label: labels['secondary'] = secondary_label
        formats = {}
        if fmt: formats['value'] = fmt
        if secondary_fmt: formats['secondary'] = secondary_fmt
        self.esql(name, grid, 'lnsMetric', index, query, vis, formats=formats or None, labels=labels, desc=desc, hide_title=True)
        self.kpi_n += 1

    def gauge(self, name, grid, index, query, fmt=FMT_PCT, desc='', colors=None, shape='arc', label=None, color=None, subtitle=None):
        """Ratio tile: query returns value and max; rendered as a metric with a progress bar in a brand colour."""
        def vis(layer_id, cols):
            v = {'layerId': layer_id, 'layerType': 'data', 'metricAccessor': 'value', 'showBar': True, 'progressDirection': 'horizontal', 'icon': 'empty',
                 'valuesTextAlign': 'left', 'titlesTextAlign': 'left', 'color': color or KPI_COLORS[self.kpi_n % len(KPI_COLORS)]}
            if subtitle: v['subtitle'] = subtitle
            if 'max' in cols: v['maxAccessor'] = 'max'
            return v
        self.esql(name, grid, 'lnsMetric', index, query, vis, formats={'value': fmt} if fmt else None, labels={'value': label or name}, desc=desc, hide_title=True)
        self.kpi_n += 1

    def xy(self, name, grid, index, query, series='bar_stacked', formats=None, labels=None, legend=True, colors=None, desc='', curve=False, value_labels=False, legend_pos='right',
           sparkline=False):
        """Query must return: x column named t (date) or x (string), optional split column named s, remaining columns are metrics.
        sparkline: compact trend without legend or gridlines."""
        if sparkline: legend = False
        def vis(layer_id, cols):
            x = 't' if 't' in cols else 'x'
            metrics = [c for c in cols if c not in ('t', 'x', 's')]
            layer = {'layerId': layer_id, 'layerType': 'data', 'accessors': metrics, 'position': 'top', 'seriesType': series, 'showGridlines': False, 'xAccessor': x,
                     'colorMapping': {'assignments': [], 'specialAssignments': [{'rule': {'type': 'other'}, 'color': {'type': 'loop'}, 'touched': False}],
                                      'paletteId': BRAND_PALETTE, 'colorMode': {'type': 'categorical'}}}
            if 's' in cols: layer['splitAccessor'] = 's'
            if colors: layer['yConfig'] = [{'forAccessor': k, 'color': v, 'axisMode': 'left'} for k, v in colors.items() if k in metrics]
            v = {'legend': {'isVisible': legend, 'position': legend_pos, 'legendSize': 'medium'}, 'valueLabels': 'show' if value_labels else 'hide', 'fittingFunction': 'Linear',
                 'axisTitlesVisibilitySettings': {'x': False, 'yLeft': False, 'yRight': False},
                 'tickLabelsVisibilitySettings': {'x': True, 'yLeft': True, 'yRight': True}, 'labelsOrientation': {'x': 0, 'yLeft': 0, 'yRight': 0},
                 'gridlinesVisibilitySettings': {'x': False, 'yLeft': not sparkline, 'yRight': not sparkline}, 'preferredSeriesType': series, 'layers': [layer], 'fillOpacity': 0.6}
            if curve: v['curveType'] = 'CURVE_MONOTONE_X'
            return v
        self.esql(name, grid, 'lnsXY', index, query, vis, formats=formats, labels=labels, desc=desc)

    def pie(self, name, grid, index, query, shape='donut', desc='', numbers='percent', legend='show', labels=None, formats=None):
        """Query returns: metric column first, then one or more group columns."""
        def vis(layer_id, cols):
            layer = {'layerId': layer_id, 'layerType': 'data', 'primaryGroups': cols[1:], 'metrics': [cols[0]], 'numberDisplay': numbers,
                     'categoryDisplay': 'default', 'legendDisplay': legend, 'nestedLegend': False, 'legendPosition': 'right', 'legendSize': 'medium',
                     'colorMapping': {'assignments': [], 'specialAssignments': [{'rule': {'type': 'other'}, 'color': {'type': 'loop'}, 'touched': False}],
                                      'paletteId': BRAND_PALETTE, 'colorMode': {'type': 'categorical'}}}
            if shape == 'mosaic' and len(cols) > 2:
                layer['primaryGroups'] = [cols[1]]; layer['secondaryGroups'] = cols[2:]
            if shape == 'donut': layer['emptySizeRatio'] = 0.4
            return {'shape': shape, 'layers': [layer]}
        self.esql(name, grid, 'lnsPie', index, query, vis, desc=desc, labels=labels, formats=formats)

    def tagcloud(self, name, grid, index, query, desc=''):
        """Query returns: value, tag."""
        def vis(layer_id, cols):
            return {'layerId': layer_id, 'tagAccessor': cols[1], 'valueAccessor': cols[0], 'maxFontSize': 60, 'minFontSize': 14, 'orientation': 'single', 'showLabel': False,
                    'colorMapping': {'assignments': [], 'specialAssignments': [{'rule': {'type': 'other'}, 'color': {'type': 'loop'}, 'touched': False}],
                                     'paletteId': BRAND_PALETTE, 'colorMode': {'type': 'categorical'}}}
        self.esql(name, grid, 'lnsTagcloud', index, query, vis, desc=desc)

    def table(self, name, grid, index, query, labels=None, formats=None, sort=None, desc='', heat=(), heat_colors=RAMP_BLUE, summary=None, page=10, dense=False):
        def vis(layer_id, cols):
            tcols = []
            for c in cols:
                tc = {'columnId': c, 'isTransposed': False}
                if c in heat: tc['colorMode'] = 'cell'; tc['palette'] = ramp_palette(heat_colors)
                if summary and c in summary: tc['summaryRow'] = summary[c]
                tcols.append(tc)
            v = {'layerId': layer_id, 'layerType': 'data', 'columns': tcols, 'paging': {'size': page, 'enabled': True}, 'headerRowHeight': 'auto', 'rowHeight': 'single',
                 'density': 'compact' if dense else 'normal'}
            if sort: v['sorting'] = {'columnId': sort[0], 'direction': sort[1]}
            return v
        self.esql(name, grid, 'lnsDatatable', index, query, vis, labels=labels, formats=formats, desc=desc)

    def heatmap(self, name, grid, index, query, desc='', palette=None, labels_in_cells=False):
        """Query returns columns: value, x, y."""
        def vis(layer_id, cols):
            return {'shape': 'heatmap', 'layerId': layer_id, 'layerType': 'data', 'xAccessor': cols[1], 'yAccessor': cols[2], 'valueAccessor': cols[0],
                    'legend': {'isVisible': True, 'position': 'right', 'type': 'heatmap_legend'},
                    'gridConfig': {'type': 'heatmap_grid', 'isCellLabelVisible': labels_in_cells, 'isYAxisLabelVisible': True, 'isXAxisLabelVisible': True,
                                   'isYAxisTitleVisible': False, 'isXAxisTitleVisible': False},
                    'palette': ramp_palette(palette or RAMP_BLUE)}
        self.esql(name, grid, 'lnsHeatmap', index, query, vis, desc=desc)

    # ------------------------------------------------------------------ map (Maps has no ES|QL source; uses the logs-* data view)
    def map(self, name, grid, geo_field, metric, query='', desc=''):
        panel_index = uid(self.key, name)
        metric_name = f"{metric['type']}_of_{metric['field']}" if metric.get('field') else 'doc_count'
        layers = [
            {'locale': 'autoselect', 'sourceDescriptor': {'type': 'EMS_TMS', 'isAutoSelect': True, 'lightModeDefault': 'road_map_desaturated'}, 'id': uid(self.key, name, 'base'),
             'label': None, 'minZoom': 0, 'maxZoom': 24, 'alpha': 1, 'visible': True, 'style': {'type': 'EMS_VECTOR_TILE', 'color': ''}, 'includeInFitToBounds': True, 'type': 'EMS_VECTOR_TILE'},
            {'sourceDescriptor': {'geoField': geo_field, 'requestType': 'point', 'resolution': 'COARSE', 'id': uid(self.key, name, 'src'), 'type': 'ES_GEO_GRID',
                                  'applyGlobalQuery': True, 'applyGlobalTime': True, 'applyForceRefresh': True, 'metrics': [metric], 'indexPatternRefName': 'layer_1_source_index_pattern'},
             'style': {'type': 'VECTOR', 'isTimeAware': True, 'properties': {
                 'icon': {'type': 'STATIC', 'options': {'value': 'marker'}},
                 'fillColor': {'type': 'DYNAMIC', 'options': {'color': 'Blues', 'colorCategory': 'palette_0', 'field': {'origin': 'source', 'name': metric_name},
                                                              'fieldMetaOptions': {'isEnabled': True, 'sigma': 3}, 'type': 'ORDINAL', 'useCustomColorRamp': False}},
                 'lineColor': {'type': 'STATIC', 'options': {'color': '#FFF'}}, 'lineWidth': {'type': 'STATIC', 'options': {'size': 1}},
                 'iconSize': {'type': 'DYNAMIC', 'options': {'minSize': 6, 'maxSize': 28, 'field': {'origin': 'source', 'name': metric_name}, 'fieldMetaOptions': {'isEnabled': True, 'sigma': 3}}},
                 'iconOrientation': {'type': 'STATIC', 'options': {'orientation': 0}}, 'labelText': {'type': 'DYNAMIC', 'options': {'field': {'origin': 'source', 'name': metric_name}}},
                 'labelColor': {'type': 'STATIC', 'options': {'color': '#000000'}}, 'labelSize': {'type': 'STATIC', 'options': {'size': 12}},
                 'labelZoomRange': {'options': {'useLayerZoomRange': True, 'minZoom': 0, 'maxZoom': 24}}, 'labelBorderColor': {'type': 'STATIC', 'options': {'color': '#FFFFFF'}},
                 'symbolizeAs': {'options': {'value': 'circle'}}, 'labelBorderSize': {'options': {'size': 'SMALL'}}, 'labelPosition': {'options': {'position': 'CENTER'}}}},
             'id': uid(self.key, name, 'layer'), 'label': name, 'minZoom': 0, 'maxZoom': 24, 'alpha': 0.75, 'visible': True, 'includeInFitToBounds': True,
             'type': 'GEOJSON_VECTOR', 'joins': [], 'disableTooltips': False, 'query': {'query': query, 'language': 'kuery'}}]
        map_state = {'adHocDataViews': [], 'zoom': 1.5, 'center': {'lon': 10, 'lat': 25}, 'timeFilters': {'from': 'now-7d', 'to': 'now'}, 'refreshConfig': {'isPaused': True, 'interval': 60000},
                     'query': {'language': 'kuery', 'query': ''}, 'filters': [],
                     'settings': {'autoFitToDataBounds': True, 'backgroundColor': '#ffffff', 'customIcons': [], 'disableInteractive': False, 'disableTooltipControl': False, 'hideToolbarOverlay': False,
                                  'hideLayerControl': False, 'hideViewControl': False, 'initialLocation': 'AUTO_FIT_TO_BOUNDS', 'fixedLocation': {'lat': 0, 'lon': 0, 'zoom': 2}, 'browserLocation': {'zoom': 2},
                                  'keydownScrollZoom': False, 'maxZoom': 24, 'minZoom': 0, 'showScaleControl': False, 'showSpatialFilters': True, 'showTimesliderToggleButton': True,
                                  'spatialFiltersAlpa': 0.3, 'spatialFiltersFillColor': '#DA8B45', 'spatialFiltersLineColor': '#DA8B45'}}
        attrs = {'title': name, 'description': desc, 'layerListJSON': json.dumps(layers), 'mapStateJSON': json.dumps(map_state),
                 'uiStateJSON': json.dumps({'isLayerTOCOpen': False, 'openTOCDetails': []}), 'references': [{'id': DV, 'name': 'layer_1_source_index_pattern', 'type': 'index-pattern'}]}
        cfg = {'attributes': attrs, 'enhancements': {}, 'hiddenLayers': [], 'isLayerTOCOpen': False, 'mapCenter': {'lat': 25, 'lon': 10, 'zoom': 1.5}, 'openTOCDetails': []}
        if desc: cfg['description'] = desc
        self.panels.append({'type': 'map', 'gridData': dict(grid, i=panel_index), 'panelIndex': panel_index, 'title': name, 'embeddableConfig': cfg})
        self.refs.append({'id': DV, 'name': f'{panel_index}:layer_1_source_index_pattern', 'type': 'index-pattern'})

    def markdown(self, name, grid, text, font=12):
        panel_index = uid(self.key, name)
        saved_vis = {'title': name, 'description': '', 'type': 'markdown', 'uiState': {}, 'params': {'fontSize': font, 'openLinksInNewTab': False, 'markdown': text},
                     'data': {'aggs': [], 'searchSource': {'query': {'query': '', 'language': 'kuery'}, 'filter': []}}}
        self.panels.append({'type': 'visualization', 'gridData': dict(grid, i=panel_index), 'panelIndex': panel_index,
                            'embeddableConfig': {'savedVis': saved_vis, 'enhancements': {}, 'hidePanelTitles': True}, 'title': ''})

    def links(self, name, grid, dashboards):
        """Kibana Links panel (by value) pointing at the other Stack UAM dashboards; keeps the current filters and time range."""
        panel_index = uid(self.key, name)
        links, refs = [], []
        for i, (key, title) in enumerate(dashboards):
            link_id = uid(self.key, name, key)
            links.append({'id': link_id, 'type': 'dashboardLink', 'label': title, 'order': i, 'destinationRefName': f'link_{link_id}_dashboard',
                          # Time range travels with the user; filters do not: every dashboard pins its own data_stream.dataset filter,
                          # and carrying them over would AND the datasets of two dashboards into an empty result.
                          'options': {'openInNewTab': False, 'useCurrentFilters': False, 'useCurrentDateRange': True}})
            refs.append({'name': f'{panel_index}:link_{link_id}_dashboard', 'type': 'dashboard', 'id': f'{PKG}-{uid(key)}'})
        attrs = {'title': name, 'description': 'Navigation between the Stack UAM dashboards.', 'layout': 'horizontal', 'links': links}
        self.panels.append({'type': 'links', 'gridData': dict(grid, i=panel_index), 'panelIndex': panel_index, 'title': name,
                            'embeddableConfig': {'attributes': attrs, 'enhancements': {}, 'hidePanelTitles': True}})
        self.refs.extend(refs)

    def vega(self, name, grid, spec, desc=''):
        panel_index = uid(self.key, name)
        saved_vis = {'title': name, 'description': desc, 'type': 'vega', 'uiState': {}, 'params': {'spec': json.dumps(spec)},
                     'data': {'aggs': [], 'searchSource': {'query': {'query': '', 'language': 'kuery'}, 'filter': []}}}
        cfg = {'savedVis': saved_vis, 'enhancements': {}}
        if desc: cfg['description'] = desc
        self.panels.append({'type': 'visualization', 'gridData': dict(grid, i=panel_index), 'panelIndex': panel_index, 'embeddableConfig': cfg, 'title': name})

    def sankey(self, name, grid, index, left, right, left_label, right_label, desc='', sum_field=None, kql='', size_left=12, size_right=12):
        """Two-stage Sankey (Vega) of left field -> right field, weighted by document count or by the sum of sum_field.
        Uses the classic Elasticsearch aggregation data source so that it honours the dashboard time range, query and filters."""
        agg = {'a': {'terms': {'field': left, 'size': size_left}, 'aggs': {'b': {'terms': {'field': right, 'size': size_right}}}}}
        if sum_field:
            agg['a']['terms']['order'] = {'v': 'desc'}; agg['a']['aggs']['v'] = {'sum': {'field': sum_field}}
            agg['a']['aggs']['b']['terms']['order'] = {'v': 'desc'}; agg['a']['aggs']['b']['aggs'] = {'v': {'sum': {'field': sum_field}}}
        # %context% injects the dashboard query/filters/time into body.query, so an extra filter has to live in a filter aggregation.
        flt = {'query_string': {'query': kql, 'analyze_wildcard': True}} if kql else {'match_all': {}}
        url = {'%context%': True, '%timefield%': '@timestamp', 'index': index, 'body': {'size': 0, 'aggs': {'f': {'filter': flt, 'aggs': agg}}}}
        size_expr = 'datum.sub.v ? datum.sub.v.value : datum.sub.doc_count'
        spec = {
            '$schema': 'https://vega.github.io/schema/vega/v5.json', 'autosize': {'type': 'fit', 'contains': 'padding'}, 'padding': {'left': 10, 'right': 10, 'top': 5, 'bottom': 5},
            'data': [
                {'name': 'raw', 'url': url, 'format': {'property': 'aggregations.f.a.buckets'}, 'transform': [
                    {'type': 'formula', 'expr': 'datum.key', 'as': 'stk1'},
                    {'type': 'flatten', 'fields': ['b.buckets'], 'as': ['sub']},
                    {'type': 'formula', 'expr': 'datum.sub.key', 'as': 'stk2'},
                    {'type': 'formula', 'expr': size_expr, 'as': 'size'},
                    {'type': 'filter', 'expr': 'datum.size > 0'}]},
                {'name': 'nodes', 'source': 'raw', 'transform': [
                    {'type': 'filter', 'expr': '!groupSelector || groupSelector.stk1 == datum.stk1 || groupSelector.stk2 == datum.stk2'},
                    {'type': 'formula', 'expr': 'datum.stk1 + \'|\' + datum.stk2', 'as': 'key'},
                    {'type': 'fold', 'fields': ['stk1', 'stk2'], 'as': ['stack', 'grpId']},
                    {'type': 'formula', 'expr': "datum.stack == 'stk1' ? datum.stk1 + ' ' + datum.stk2 : datum.stk2 + ' ' + datum.stk1", 'as': 'sortField'},
                    {'type': 'stack', 'groupby': ['stack'], 'sort': {'field': 'sortField', 'order': 'descending'}, 'field': 'size'},
                    {'type': 'formula', 'expr': '(datum.y0 + datum.y1) / 2', 'as': 'yc'}]},
                {'name': 'groups', 'source': 'nodes', 'transform': [
                    {'type': 'aggregate', 'groupby': ['stack', 'grpId'], 'fields': ['size'], 'ops': ['sum'], 'as': ['total']},
                    {'type': 'stack', 'groupby': ['stack'], 'sort': {'field': 'grpId', 'order': 'descending'}, 'field': 'total'},
                    {'type': 'formula', 'expr': "scale('y', datum.y0)", 'as': 'scaledY0'},
                    {'type': 'formula', 'expr': "scale('y', datum.y1)", 'as': 'scaledY1'},
                    {'type': 'formula', 'expr': "datum.stack == 'stk1'", 'as': 'rightLabel'},
                    {'type': 'formula', 'expr': "datum.total / domain('y')[1]", 'as': 'percentage'}]},
                {'name': 'destinationNodes', 'source': 'nodes', 'transform': [{'type': 'filter', 'expr': "datum.stack == 'stk2'"}]},
                {'name': 'edges', 'source': 'nodes', 'transform': [
                    {'type': 'filter', 'expr': "datum.stack == 'stk1'"},
                    {'type': 'lookup', 'from': 'destinationNodes', 'key': 'key', 'fields': ['key'], 'as': ['target']},
                    {'type': 'linkpath', 'orient': 'horizontal', 'shape': 'diagonal', 'sourceY': {'expr': "scale('y', datum.yc)"}, 'sourceX': {'expr': "scale('x', 'stk1') + bandwidth('x')"},
                     'targetY': {'expr': "scale('y', datum.target.yc)"}, 'targetX': {'expr': "scale('x', 'stk2')"}},
                    {'type': 'formula', 'expr': "range('y')[0] - scale('y', datum.size)", 'as': 'strokeWidth'},
                    {'type': 'formula', 'expr': "datum.size / domain('y')[1]", 'as': 'percentage'}]}],
            'scales': [
                {'name': 'x', 'type': 'band', 'range': 'width', 'domain': ['stk1', 'stk2'], 'paddingOuter': 0.02, 'paddingInner': 0.96},
                {'name': 'y', 'type': 'linear', 'range': 'height', 'domain': {'data': 'nodes', 'field': 'y1'}},
                {'name': 'color', 'type': 'ordinal', 'range': [E_DARKBLUE, E_MINT, E_ORANGE, E_PINK, E_BLUE, E_YELLOW, E_TEAL, E_GREEN, E_LIGHTBLUE, '#5BA09E', '#FF6F9A', E_INK],
                 'domain': {'data': 'raw', 'field': 'stk1'}},
                {'name': 'stackNames', 'type': 'ordinal', 'range': [left_label, right_label], 'domain': ['stk1', 'stk2']}],
            'axes': [{'orient': 'top', 'scale': 'x', 'domain': False, 'ticks': False, 'labelPadding': 6, 'labelFontWeight': 'bold', 'labelFontSize': 12,
                      'encode': {'labels': {'update': {'text': {'scale': 'stackNames', 'field': 'value'}, 'align': {'signal': "datum.value == 'stk1' ? 'left' : 'right'"},
                                                       'dx': {'signal': "datum.value == 'stk1' ? -bandwidth('x') / 2 : bandwidth('x') / 2"}}}}}],
            'marks': [
                # Lens panels say "No results found" on their own; a Vega panel would just stay blank under its column headers.
                {'type': 'text', 'name': 'emptyMark', 'interactive': False, 'encode': {'update': {
                    'x': {'signal': 'width / 2'}, 'y': {'signal': 'height / 2'}, 'align': {'value': 'center'}, 'baseline': {'value': 'middle'},
                    'fill': {'value': '#69707d'}, 'fontSize': {'value': 14},
                    'text': {'signal': "length(data('raw')) ? '' : 'No results found'"}}}},
                {'type': 'path', 'name': 'edgeMark', 'from': {'data': 'edges'}, 'clip': True, 'encode': {'update': {
                    'stroke': [{'test': "groupSelector && groupSelector.stack == 'stk1'", 'scale': 'color', 'field': 'stk2'}, {'scale': 'color', 'field': 'stk1'}],
                    'strokeWidth': {'field': 'strokeWidth'}, 'path': {'field': 'path'},
                    'strokeOpacity': {'signal': "!groupSelector && (groupHover.stk1 == datum.stk1 || groupHover.stk2 == datum.stk2) ? 0.85 : 0.35"},
                    'zindex': {'signal': "!groupSelector && (groupHover.stk1 == datum.stk1 || groupHover.stk2 == datum.stk2) ? 1 : 0"},
                    'tooltip': {'signal': "datum.stk1 + ' \u2192 ' + datum.stk2 + '   ' + format(datum.size, ',.0f') + ' (' + format(datum.percentage, '.1%') + ')'"}},
                    'hover': {'strokeOpacity': {'value': 1}}}},
                {'type': 'rect', 'name': 'groupMark', 'from': {'data': 'groups'}, 'encode': {
                    'enter': {'fill': {'scale': 'color', 'field': 'grpId'}, 'width': {'scale': 'x', 'band': 1}},
                    'update': {'x': {'scale': 'x', 'field': 'stack'}, 'y': {'field': 'scaledY0'}, 'y2': {'field': 'scaledY1'}, 'fillOpacity': {'value': 0.85}, 'cornerRadius': {'value': 2},
                               'tooltip': {'signal': "datum.grpId + '   ' + format(datum.total, ',.0f') + ' (' + format(datum.percentage, '.1%') + ')'"}},
                    'hover': {'fillOpacity': {'value': 1}}}},
                {'type': 'text', 'from': {'data': 'groups'}, 'interactive': False, 'encode': {'update': {
                    'x': {'signal': "scale('x', datum.stack) + (datum.rightLabel ? bandwidth('x') + 6 : -6)"}, 'yc': {'signal': '(datum.scaledY0 + datum.scaledY1) / 2'},
                    'align': {'signal': "datum.rightLabel ? 'left' : 'right'"}, 'baseline': {'value': 'middle'}, 'fontSize': {'value': 11}, 'fill': {'value': E_INK},
                    'text': {'signal': "abs(datum.scaledY0 - datum.scaledY1) > 11 ? truncate(datum.grpId, 42) : ''"}}}},
                {'type': 'text', 'name': 'groupReset', 'encode': {'enter': {'x': {'signal': 'width / 2'}, 'y': {'value': 10}, 'align': {'value': 'center'}, 'fontSize': {'value': 11}, 'fill': {'value': E_BLUE}},
                    'update': {'text': {'signal': "groupSelector ? 'Click to reset the selection' : ''"}}}}],
            'signals': [
                {'name': 'groupHover', 'value': {}, 'on': [{'events': '@groupMark:mouseover', 'update': "{stk1: datum.stack == 'stk1' && datum.grpId, stk2: datum.stack == 'stk2' && datum.grpId}"},
                                                           {'events': 'mouseout', 'update': '{}'}]},
                {'name': 'groupSelector', 'value': False, 'on': [{'events': '@groupMark:click!', 'update': "{stack: datum.stack, stk1: datum.stack == 'stk1' && datum.grpId, stk2: datum.stack == 'stk2' && datum.grpId}"},
                                                                 {'events': [{'type': 'click', 'markname': 'groupReset'}, {'type': 'dblclick'}], 'update': 'false'}]}]}
        self.vega(name, grid, spec, desc=desc)

    def section(self, y, title, question, h=2, collapsed=None, action=None, watch=None):
        """Start a collapsible dashboard section at absolute row y. With `action`, the section gets an explainer column on the
        left (what the panels answer, a caveat, and what to do about it) and its panels are laid out to the right of it; without,
        a slim guide strip states the question. Sections are open by default (the Overview section asks to be collapsed)."""
        if collapsed is None: collapsed = False
        sec = {'title': title, 'collapsed': collapsed, 'gridData': {'i': uid(self.key, 'section', title), 'y': y}}
        self.sections.append(sec)
        if action:
            parts = [f'**{question}**', '']
            if watch: parts += [f'*Note: {watch}*', '']
            parts.append(action)
            self.markdown(f'section-{title}', G(0, y, EXPL_W, 4), '\n'.join(parts), font=EXPL_FONT)
            sec['explain'] = self.panels[-1]['panelIndex']
            return y
        if question: self.markdown(f'section-{title}', G(0, y, 48, h), f'> {question}', font=12)
        return y + (h if question else 0)

    def end_section(self, y):
        """Close the current section at row y: panels placed from y on are top level again (until the next section)."""
        self.sections[-1]['end'] = y
        return y

    def _apply_sections(self):
        """Move panels into the section whose row range contains them; panel rows become relative to the section.
        Sections with an explainer column get their panels squeezed into the columns right of it (shared boundaries map to the
        same column, so panels neither overlap nor leave gaps) and the explainer stretched to the height of the section."""
        secs = sorted(self.sections, key=lambda s: s['gridData']['y'])
        members = {s['gridData']['i']: [] for s in secs}
        for p in self.panels:
            g = p['gridData']
            owner = None
            for sct in secs:
                if g['y'] >= sct['gridData']['y'] and (sct.get('end') is None or g['y'] < sct['end']): owner = sct
            if owner:
                g['sectionId'] = owner['gridData']['i']; g['y'] -= owner['gridData']['y']; members[owner['gridData']['i']].append(p)
            else:
                # Top-level panels keep absolute rows; a section above them only occupies its header row in the main grid,
                # so the rows the generator reserved for its content are given back (the panels move up, no gap).
                g['y'] -= sum(sct['end'] - sct['gridData']['y'] - 1 for sct in secs if sct.get('end') is not None and sct['end'] <= g['y'])
        for sct in secs:
            ex = sct.pop('explain', None); sct.pop('end', None)
            if not ex: continue
            col = lambda x: round(EXPL_W + x * (48 - EXPL_W) / 48)
            span = 0
            for p in members[sct['gridData']['i']]:
                g = p['gridData']
                if p['panelIndex'] == ex: continue
                x2 = col(g['x'] + g['w']); g['x'] = col(g['x']); g['w'] = x2 - g['x']
                span = max(span, g['y'] + g['h'])
            for p in members[sct['gridData']['i']]:
                if p['panelIndex'] == ex: p['gridData']['h'] = max(span, 4)
        return secs

    def build(self):
        ids = [p['panelIndex'] for p in self.panels]
        assert len(ids) == len(set(ids)), f'duplicate panel names in {self.key}'
        dash_id = f'{PKG}-{uid(self.key)}'
        sections = self._apply_sections()
        refs = list(self.refs)
        filters = []
        if self.datasets:
            filt, ref = dataset_filter(self.datasets, 0)
            refs.append(ref); filters.append(filt)
        controls = {}
        for i, ctl in enumerate(self.controls):
            field, label, selected = (ctl + (None,))[:3]
            cid = uid(self.key, 'control', field)
            # small + grow: the controls share one line whatever their number, instead of wrapping onto a second one
            controls[cid] = {'type': 'optionsListControl', 'order': i, 'grow': True, 'width': 'small',
                             'explicitInput': {'id': cid, 'fieldName': field, 'title': label, 'grow': True, 'width': 'small', 'enhancements': {}, 'searchTechnique': 'prefix'}}
            if selected: controls[cid]['explicitInput']['selectedOptions'] = list(selected)
            refs.append({'id': DV, 'name': f'controlGroup_{cid}:optionsListDataView', 'type': 'index-pattern'})
        attrs = {'title': self.title, 'description': self.description, 'version': 1, 'timeRestore': False, 'panelsJSON': json.dumps(self.panels),
                 'optionsJSON': json.dumps({'useMargins': True, 'syncColors': True, 'syncCursor': True, 'syncTooltips': True, 'hidePanelTitles': False}),
                 'kibanaSavedObjectMeta': {'searchSourceJSON': json.dumps({'query': {'query': '', 'language': 'kuery'}, 'filter': filters})}}
        if sections: attrs['sections'] = sections
        if controls:
            attrs['controlGroupInput'] = {'chainingSystem': 'HIERARCHICAL', 'controlStyle': 'oneLine', 'showApplySelections': False,
                                          'ignoreParentSettingsJSON': json.dumps({'ignoreFilters': False, 'ignoreQuery': False, 'ignoreTimerange': False, 'ignoreValidations': False}),
                                          'panelsJSON': json.dumps(controls)}
        return {'attributes': attrs, 'coreMigrationVersion': '8.8.0', 'typeMigrationVersion': '10.2.0', 'id': dash_id, 'managed': False, 'references': refs, 'type': 'dashboard'}


def dataset_filter(datasets, idx):
    ref_name = f'kibanaSavedObjectMeta.searchSourceJSON.filter[{idx}].meta.index'
    if len(datasets) == 1:
        f = {'$state': {'store': 'appState'}, 'meta': {'alias': None, 'disabled': False, 'field': 'data_stream.dataset', 'indexRefName': ref_name, 'key': 'data_stream.dataset',
                                                     'negate': False, 'params': {'query': datasets[0]}, 'type': 'phrase'}, 'query': {'match_phrase': {'data_stream.dataset': datasets[0]}}}
    else:
        f = {'$state': {'store': 'appState'}, 'meta': {'alias': None, 'disabled': False, 'field': 'data_stream.dataset', 'indexRefName': ref_name, 'key': 'data_stream.dataset',
                                                     'negate': False, 'params': list(datasets), 'type': 'phrases'},
             'query': {'bool': {'minimum_should_match': 1, 'should': [{'match_phrase': {'data_stream.dataset': d}} for d in datasets]}}}
    return f, {'id': DV, 'name': ref_name, 'type': 'index-pattern'}


def write(obj):
    d = os.path.join(OUT, obj['type']); os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, obj['id'] + '.json'), 'w') as f:
        json.dump(obj, f, indent=4, ensure_ascii=False); f.write('\n')


def G(x, y, w, h):
    return {'x': x, 'y': y, 'w': w, 'h': h}


NAV_H = 2          # Links strip
HEADER_H = 9       # title, hook and one bullet per pillar in a single markdown block (height set by hand in Kibana)
ABOUT_H = 12


def hero(d, nav, title, blurb, answers=(), source='', tips='', h=ABOUT_H, intro=None, pillars=()):
    """Dashboard header, kept to two data-less panels: a Links strip to the other Stack UAM dashboards and one markdown block
    with the title, a one-line hook and one bullet per 'pillar' (the things the dashboard tells you, in the order of its
    sections). The full introduction (questions answered, data sources, how to read it) sits in a collapsed section."""
    d.links('Stack UAM dashboards', G(0, 0, 48, NAV_H), nav)
    parts = [f'## {title}', intro or (blurb.split(". ")[0].rstrip(".") + ".")]
    parts += [f'- {k}: {v}' for k, v in pillars]
    hh = HEADER_H if len(pillars) <= 4 else HEADER_H + 2
    d.markdown('hero', G(0, NAV_H, 48, hh), '\n'.join(parts), font=12)
    y = NAV_H + hh
    d.section(y, 'Overview', '', collapsed=True)
    parts = [blurb, '']
    if answers:
        parts.append('**Questions answered**')
        parts.extend(f'- {a}' for a in answers)
        parts.append('')
    if source: parts.append(f'**Where the data comes from**: {source}')
    if tips: parts.append(f'\n**How to read it**: {tips}')
    d.markdown('about', G(0, y, 48, h), '\n'.join(parts), font=10)
    return d.end_section(y + h)


DENIED_PAL = alert_palette()
KPI_H = 6
EXPL_W = 10        # width of the explainer column at the left of a section
EXPL_FONT = 11
BANNER_H, CMP_H, TREND_H = 4, 5, 7
BLOCK_H = BANNER_H + CMP_H + TREND_H
WINDOWS = ((7, 'Last 7 days'), (30, 'Last 30 days'), (90, 'Last 90 days'))


def kpi_block(d, x, y, w, name, color, index, measure, cond='', fmt=None, unit='', desc=''):
    """Headline block for one measure: a coloured banner with the value for the selected time range, three comparison tiles over fixed
    windows (last 7, 30 and 90 days, independent of the time picker so that they always read the same way) and a trend sparkline."""
    where = f'WHERE {cond} | ' if cond else ''
    d.metric(name, G(x, y, w, BANNER_H), index, f'{where}STATS value = {measure}', color=color, fmt=fmt, label=name.upper(), subtitle=unit or 'selected time range',
             align='center', desc=f'{desc} Value for the time range selected in the time picker.')
    tw = w // 3
    for i, (days, lab) in enumerate(WINDOWS):
        fixed = f'WHERE {cond} AND @timestamp >= NOW() - {days} day' if cond else f'WHERE @timestamp >= NOW() - {days} day'
        d.metric(f'{name} {lab}', G(x + i * tw, y + BANNER_H, tw, CMP_H), index, f'NOTIME|{fixed} | STATS value = {measure}', color='none', fmt=fmt, label=lab, subtitle=unit or None,
                 desc=f'{desc} Fixed window: the last {days} days up to now, regardless of the time picker, so that the three tiles can be compared at a glance.')
    d.xy(f'{name} over time', G(x, y + BANNER_H + CMP_H, w, TREND_H), index, f'{where}STATS value = {measure} BY t = {BUCKET}', series='bar', sparkline=True,
         labels={'value': name}, colors={'value': color}, formats={'value': fmt} if fmt else None, desc=f'{desc} Per time bucket over the selected time range.')


def headline(d, y, blocks, side):
    """First screen of a dashboard: two or three KPI blocks and a breakdown panel at their right. `side` is called with the grid for that panel."""
    n = len(blocks); side_w = 12 if n == 3 else 18
    bw = (48 - side_w) // n
    for i, b in enumerate(blocks):
        kpi_block(d, i * bw, y, bw, **b)
    side(G(n * bw, y, side_w, BLOCK_H))
    return y + BLOCK_H


def tile_row(n):
    """Column positions and widths for n tiles across the 48 columns."""
    edges = [round(i * 48 / n) for i in range(n + 1)]
    return [(edges[i], edges[i + 1] - edges[i]) for i in range(n)]


ROW_H = 5
ANSWER_H = 4       # row of answer tiles at the top of an Executive Summary section
EVID_H = 10        # evidence panels below them
ML_JOBS = ['stack_uam_failed_logins', 'stack_uam_unusual_user_activity', 'stack_uam_rare_user_action', 'stack_uam_unusual_search_volume', 'stack_uam_rare_index_for_user', 'stack_uam_slow_search_latency']
ML_EXPLORER = "ml/explorer#/?_g=(ml:(jobIds:!(" + ','.join(ML_JOBS) + ")))"


def ml_anomalies_table(d, name, grid, desc=''):
    """Anomalies raised by the Stack UAM ML jobs. Form based Lens table on an ad hoc data view over the shared ML results alias:
    unlike ES|QL it degrades to 'No results' when the jobs (and therefore the results index) do not exist yet."""
    panel_index, layer_id, adhoc = uid(d.key, name), uid(d.key, name, 'layer'), uid(d.key, 'adhoc', 'ml-anomalies')
    c_job, c_entity, c_score, c_count, c_last = (uid(d.key, name, c) for c in ('job', 'entity', 'score', 'count', 'last'))
    entity_script = ("String v = null; "
                     "if (doc.containsKey('over_field_value') && doc['over_field_value'].size() > 0) { v = doc['over_field_value'].value; } "
                     "else if (doc.containsKey('partition_field_value') && doc['partition_field_value'].size() > 0) { v = doc['partition_field_value'].value; } "
                     "else if (doc.containsKey('by_field_value') && doc['by_field_value'].size() > 0) { v = doc['by_field_value'].value; } "
                     "if (v != null) { emit(v); }")
    terms = lambda label, field, size: {'label': label, 'customLabel': True, 'dataType': 'string', 'operationType': 'terms', 'scale': 'ordinal', 'sourceField': field, 'isBucketed': True,
                                        'params': {'size': size, 'orderBy': {'type': 'column', 'columnId': c_score}, 'orderDirection': 'desc', 'otherBucket': False, 'missingBucket': False,
                                                   'parentFormat': {'id': 'terms'}, 'include': [], 'exclude': [], 'includeIsRegex': False, 'excludeIsRegex': False}}
    columns = {
        c_job: terms('Detector', 'job_id', 20),
        c_entity: terms('Who or what', 'stack_uam_entity', 5),
        c_score: {'label': 'Max anomaly score', 'customLabel': True, 'dataType': 'number', 'operationType': 'max', 'sourceField': 'record_score', 'isBucketed': False, 'scale': 'ratio',
                  'params': {'format': {'id': 'number', 'params': {'decimals': 0}}}},
        c_count: {'label': 'Anomalies', 'customLabel': True, 'dataType': 'number', 'operationType': 'count', 'sourceField': '___records___', 'isBucketed': False, 'scale': 'ratio', 'params': {'emptyAsNull': True}},
        c_last: {'label': 'Last seen', 'customLabel': True, 'dataType': 'date', 'operationType': 'max', 'sourceField': 'timestamp', 'isBucketed': False, 'scale': 'ratio'},
    }
    attrs = {
        'title': name, 'description': desc, 'visualizationType': 'lnsDatatable', 'type': 'lens', 'references': [],
        'state': {
            'visualization': {'layerId': layer_id, 'layerType': 'data', 'paging': {'size': 10, 'enabled': True}, 'headerRowHeight': 'auto', 'rowHeight': 'single', 'density': 'compact',
                              'sorting': {'columnId': c_score, 'direction': 'desc'},
                              'columns': [{'columnId': c_job, 'isTransposed': False}, {'columnId': c_entity, 'isTransposed': False},
                                          {'columnId': c_score, 'isTransposed': False, 'colorMode': 'cell', 'palette': ramp_palette(RAMP_WARM, range_type='number', rmin=0, rmax=100)},
                                          {'columnId': c_count, 'isTransposed': False}, {'columnId': c_last, 'isTransposed': False}]},
            'query': {'query': 'result_type : "record" and job_id : stack_uam_* and record_score >= 10', 'language': 'kuery'}, 'filters': [],
            'datasourceStates': {'formBased': {'layers': {layer_id: {'columns': columns, 'columnOrder': [c_job, c_entity, c_score, c_count, c_last], 'incompleteColumns': {}, 'sampling': 1,
                                                                     'ignoreGlobalFilters': True}}}},
            'internalReferences': [{'type': 'index-pattern', 'id': adhoc, 'name': f'indexpattern-datasource-layer-{layer_id}'}],
            'adHocDataViews': {adhoc: {'id': adhoc, 'title': '.ml-anomalies-*', 'timeFieldName': 'timestamp', 'sourceFilters': [], 'fieldFormats': {},
                                       'runtimeFieldMap': {'stack_uam_entity': {'type': 'keyword', 'script': {'source': entity_script}}}, 'fieldAttrs': {},
                                       'allowNoIndex': True, 'name': 'Stack UAM anomalies', 'allowHidden': True}},
        },
    }
    cfg = {'attributes': attrs, 'enhancements': {}}
    if desc: cfg['description'] = desc
    d.panels.append({'type': 'lens', 'gridData': dict(grid, i=panel_index), 'panelIndex': panel_index, 'title': name, 'embeddableConfig': cfg})


# ============================================================================== 0. Executive Summary
def build_executive(nav):
    dash_cond = 'stack_uam.domain == "saved_object" AND kibana.saved_object.type == "dashboard" AND stack_uam.operation == "access"'
    people_cond = 'stack_uam.origination == "kibana"'
    dash_views, people = f'WHERE {dash_cond}', f'WHERE {people_cond}'
    d = Dash('executive', '[Stack UAM] Executive Summary',
             'One page for stakeholders: the headline numbers, then one section per detailed Stack UAM dashboard, each opening with its answers followed by the evidence.',
             [DS[ACT], DS[SEARCH], DS[SLOW], DS[REQ], 'stack_uam.kibana_resources'], controls=[('stack_uam.deployment', 'Deployment')])
    link = lambda key, title: title   # plain names: Fleet rewrites dashboard ids outside the default space, so id links would break there; the Links strip navigates
    y = hero(d, nav, 'Executive Summary',
             'How the Elastic platform is being used: headline numbers, and one section per detailed Stack UAM dashboard. '
             'All figures come from the Kibana and Elasticsearch audit logs.',
             intro='**How is your Elastic estate being used?** One dashboard per user activity monitoring facet; navigate for detail.',
             pillars=[(link('overview', 'Kibana Activity Overview'), 'who uses Kibana, how often, and for what'),
                      (link('saved_objects', 'Saved Objects'), 'which dashboards and data views are used, and which have become shelfware'),
                      (link('authentication', 'Authentication and Sessions'), 'who logs in, how, from where, and who fails'),
                      (link('search', 'Elasticsearch Search Activity'), 'who makes Elasticsearch work, on which data, and what is slow'),
                      (link('queries', 'Query Analysis'), 'what the queries ask for: fields, clause types and recurring shapes'),
                      (link('requests', 'Kibana Requests to Elasticsearch'), 'what each dashboard costs, in Elasticsearch searches per click')],
             answers=['**Kibana Activity Overview**: how many people use Kibana, is that growing, who are the heaviest users?',
                      '**Saved Objects**: which dashboards have an audience, what share was opened in the last 30 days, which are shelfware?',
                      '**Authentication and Sessions**: are logins failing, from where, and is anything unusual going on?',
                      '**Elasticsearch Search Activity**: is the search load people or automation, which data is queried, what is slow?',
                      '**Query Analysis**: which fields and clause types do the queries use, and are there expensive patterns?',
                      '**Kibana Requests to Elasticsearch**: how many searches does one Kibana click cause, and which dashboards cost the most?'],
             source='Kibana audit log (people, sessions, dashboards), Elasticsearch audit log (searches), search slow log (latency), the `kibana_resources` lookup (dashboard names, last use) and the Stack UAM anomaly detection jobs.',
             tips='Each section starts with a row of tiles that answer overarching questions. Choose X days in the time picker for trends; the fixed 7/30/90 day tiles, the 30 day comparison and the last-use tiles ignore the time picker and always show the latest state. '
                  'Hover the (i) of any panel for what it means and what to do about it; the navigation strip opens the detailed dashboards with the same time range.')
    y = headline(d, y, [
        dict(name='Active users', color=E_PINK, index=ACT, measure='COUNT_DISTINCT(user.name)', cond='stack_uam.actor.type != "service_account"', unit='people who used Kibana',
             desc='People who did anything in Kibana (service accounts excluded).'),
        dict(name='Dashboards opened', color=E_YELLOW, index=ACT, measure='COUNT_DISTINCT(kibana.saved_object.id)', cond=dash_cond, unit='distinct dashboards',
             desc='Distinct dashboards that somebody opened.'),
        dict(name='Searches by people', color=E_TEAL, index=SEARCH, measure='COUNT(*)', cond=people_cond, fmt=FMT_NUMBER, unit='Elasticsearch searches for Kibana users',
             desc='Elasticsearch searches issued to serve a person in Kibana.')],
        lambda g: d.pie('What people use', g, ACT, 'WHERE stack_uam.actor.type != "service_account" | STATS events = COUNT(*) BY stack_uam.domain, stack_uam.resource.type_label | SORT events DESC | LIMIT 40', shape='treemap',
                        desc='Activity of people by resource domain and resource type. Larger boxes are busier kinds of content.'))
    def answers(y, tiles):
        """A row of small tiles that state the answer to the section question, one tile per `tiles` entry (callable taking a grid)."""
        for (x, w), add in zip(tile_row(len(tiles)), tiles):
            add(G(x, y, w, ANSWER_H))
        return y + ANSWER_H

    nsa = 'stack_uam.actor.type != "service_account"'
    login_ok = 'event.action == "user_login" AND event.outcome == "success"'
    an = 'WHERE stack_uam.search.field_count > 0 OR stack_uam.search.has_aggregations == true'
    known = 'NOTIME|WHERE stack_uam.resource.type_label == "Dashboard"'
    # --- 1. Kibana Activity Overview
    y = d.section(y, 'Kibana Activity: How busy is Kibana, who uses it, and is that growing?', '', collapsed=False)
    y = answers(y, (
        lambda g: d.metric('Active users last 30 days', g, ACT, f'NOTIME|WHERE {nsa} | STATS value = COUNT_DISTINCT(user.name) WHERE @timestamp >= NOW() - 30 day, prev = COUNT_DISTINCT(user.name) WHERE @timestamp < NOW() - 30 day AND @timestamp >= NOW() - 60 day '
                           '| EVAL secondary = CASE(prev > 0, (TO_DOUBLE(value) - prev) / prev, NULL) | KEEP value, secondary',
                           icon='users', color=E_PINK, label='Active users, last 30 days', secondary_label='vs the 30 days before', secondary_fmt=FMT_PCT, subtitle='people who did anything in Kibana',
                           desc='People active in the last 30 days (service accounts excluded) and the change against the 30 days before that. Ignores the time picker.'),
        lambda g: d.gauge('Returning users', g, ACT, f'NOTIME|WHERE {nsa} AND @timestamp >= NOW() - 60 day | STATS first_seen = MIN(@timestamp), last_seen = MAX(@timestamp) BY user.name '
                          '| STATS returning = COUNT(*) WHERE first_seen < NOW() - 30 day AND last_seen >= NOW() - 30 day, active = COUNT(*) WHERE last_seen >= NOW() - 30 day | EVAL value = CASE(active > 0, TO_DOUBLE(returning) / active, 0.0), max = 1.0 | KEEP value, max',
                          color=E_BLUE, label='Returning users', subtitle="share of last month's users also active the month before",
                          desc='Of the people active in the last 30 days, the share who were already active in the 30 days before: retention rather than one-off visits. Ignores the time picker.'),
        lambda g: d.metric('Sessions per user', g, ACT, f'WHERE {nsa} | STATS s = COUNT_DISTINCT(kibana.session_id), u = COUNT_DISTINCT(user.name) | EVAL value = CASE(u > 0, TO_DOUBLE(s) / u, 0.0) | KEEP value',
                           fmt=FMT_DEC1, icon='clock', color=E_TEAL, label='Sessions per user', subtitle='how often people come back in the selected range',
                           desc='Distinct Kibana sessions divided by distinct people, over the selected time range. Rising with a flat user count means the same people, more often.'),
        lambda g: d.metric('Writes', g, ACT, 'WHERE stack_uam.write == true | STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)', icon='pencil', color=E_YELLOW,
                           secondary_label='people making changes', subtitle='creations, changes and deletions', desc='Creations, changes and deletions in the selected range, and how many people made them. Most users only read; the writers are the content owners.')))
    d.xy('Active users and sessions over time', G(0, y, 22, EVID_H), ACT, f'WHERE {nsa} | STATS users = COUNT_DISTINCT(user.name), sessions = COUNT_DISTINCT(kibana.session_id) BY t = {BUCKET}',
         series='line', curve=True, labels={'users': 'Active users', 'sessions': 'Sessions'}, colors={'users': E_BLUE, 'sessions': E_TEAL}, legend_pos='bottom',
         desc='Distinct people and distinct Kibana sessions per time bucket. A flat or falling user line with a rising session line means the same people, more often.')
    d.table('Top users', G(22, y, 26, EVID_H), ACT,
            f'WHERE {nsa} | STATS events = COUNT(*), sessions = COUNT_DISTINCT(kibana.session_id), resources = COUNT_DISTINCT(stack_uam.resource.id), '
            'writes = COUNT(*) WHERE (stack_uam.write == true), denied = COUNT(*) WHERE (stack_uam.denied == true), last_seen = MAX(@timestamp) BY user = user.name '
            '| SORT events DESC | LIMIT 10 | KEEP user, events, sessions, resources, writes, denied, last_seen',
            labels={'user': 'User', 'events': 'Events', 'sessions': 'Sessions', 'resources': 'Resources', 'writes': 'Writes', 'denied': 'Denied', 'last_seen': 'Last seen'},
            sort=('events', 'desc'), heat=('events',), dense=True, desc='The ten busiest people: what they touched, what they changed, and whether anything was refused. Involve them before changing what they rely on.')
    y += EVID_H
    # --- 2. Saved Objects
    y = d.section(y, 'Saved Objects: Which dashboards earn their keep, and which are shelfware?', '', collapsed=False)
    y = answers(y, (
        lambda g: d.metric('Dashboards known', g, RES_INDEX, f'{known} | STATS value = COUNT(*)', icon='dashboardApp', color=E_BLUE, label='Dashboards known to the audit trail', subtitle='ever opened by anyone',
                           desc='Dashboards that somebody has opened at least once since audit logging started. Dashboards never opened do not appear in the audit trail at all. Ignores the time picker.'),
        lambda g: d.metric('Dashboards used in the last 30 days', g, RES_INDEX, f'{known} | STATS value = COUNT(*) WHERE stack_uam.resource.last_seen >= NOW() - 30 day, total = COUNT(*) | EVAL secondary = CASE(total > 0, TO_DOUBLE(value) / total, 0.0) | KEEP value, secondary',
                           icon='check', color=E_TEAL, label='Opened in the last 30 days', secondary_label='of known dashboards', secondary_fmt=FMT_PCT, subtitle='still in use',
                           desc='Dashboards somebody opened in the last 30 days, and their share of all known dashboards. Ignores the time picker.'),
        lambda g: d.metric('Dashboards idle for 90 days', g, RES_INDEX, f'{known} | STATS value = COUNT(*) WHERE stack_uam.resource.last_seen < NOW() - 90 day', icon='clock', color=E_ORANGE,
                           label='Not opened for 90 days', subtitle='candidate shelfware', desc='Dashboards nobody has opened for 90 days. Review them with their owners before deleting. Ignores the time picker.'),
        lambda g: d.gauge('Dashboards with a shared audience', g, ACT, f'{dash_views} | STATS viewers = COUNT_DISTINCT(user.name) BY kibana.saved_object.id | STATS shared = COUNT(*) WHERE viewers > 1, total = COUNT(*) '
                          '| EVAL value = CASE(total > 0, TO_DOUBLE(shared) / total, 0.0), max = 1.0 | KEEP value, max',
                          color=E_YELLOW, label='Dashboards with more than one viewer', subtitle='of the dashboards opened in the selected range',
                          desc='Share of the dashboards opened in the selected time range that more than one person opened. Low means dashboards are personal tools rather than shared assets.')))
    d.xy('Dashboards by audience', G(0, y, 16, EVID_H), ACT, f'{dash_views} AND stack_uam.resource.title IS NOT NULL | STATS viewers = COUNT_DISTINCT(user.name) BY x = stack_uam.resource.title | SORT viewers DESC | LIMIT 10',
         series='bar_horizontal', labels={'viewers': 'Distinct viewers'}, legend=False, value_labels=True, colors={'viewers': E_BLUE},
         desc='The ten dashboards opened by the most different people. Audience, not views, is the measure of shared value.')
    d.pie('Dashboards by last use', G(16, y, 10, EVID_H), RES_INDEX,
          f'{known} | EVAL age = CASE(stack_uam.resource.last_seen >= NOW() - 7 day, "1. used this week", stack_uam.resource.last_seen >= NOW() - 30 day, "2. used this month", '
          'stack_uam.resource.last_seen >= NOW() - 90 day, "3. used this quarter", "4. not used for 90 days") | STATS dashboards = COUNT(*) BY age | SORT age ASC',
          desc='Every dashboard the audit trail has seen, grouped by how recently somebody opened it. Ignores the time picker.')
    d.table('Dashboards nobody has opened recently', G(26, y, 22, EVID_H), RES_INDEX,
            f'{known} | EVAL days_idle = DATE_DIFF("day", stack_uam.resource.last_seen, NOW()) | SORT stack_uam.resource.last_seen ASC | LIMIT 100 '
            '| KEEP stack_uam.resource.title, kibana.space_id, stack_uam.resource.last_user, days_idle',
            labels={'stack_uam.resource.title': 'Dashboard', 'kibana.space_id': 'Space', 'stack_uam.resource.last_user': 'Last opened by', 'days_idle': 'Days idle'},
            sort=('days_idle', 'desc'), heat=('days_idle',), heat_colors=RAMP_WARM, dense=True,
            desc='Dashboards ordered by how long it has been since anyone opened them. Review the top of this list with their owners before deleting. Ignores the time picker.')
    y += EVID_H
    # --- 3. Authentication and Sessions
    y = d.section(y, 'Authentication and Sessions: Who logs in, who does not, and is anything unusual going on?', '', collapsed=False)
    y = answers(y, (
        lambda g: d.metric('Successful logins', g, ACT, f'WHERE {login_ok} | STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)', icon='user', color=E_TEAL,
                           secondary_label='people', subtitle='Kibana logins that succeeded', desc='Successful user_login events and the number of distinct people behind them.'),
        lambda g: d.metric('Failed logins', g, ACT, 'WHERE stack_uam.authentication_failed == true | STATS value = COUNT(*), secondary = COUNT_DISTINCT(client.ip)', icon='alert', palette=DENIED_PAL,
                           secondary_label='source addresses', subtitle='Kibana login attempts that failed', desc='Failed Kibana logins and the number of distinct source addresses. Pink when above zero. One user from many addresses is credential stuffing; many users from one address is a proxy or a broken integration.'),
        lambda g: d.metric('Denied actions', g, ACT, 'WHERE stack_uam.denied == true | STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)', icon='lock', palette=DENIED_PAL,
                           secondary_label='users affected', subtitle='refused for lack of privilege', desc='Actions refused for lack of privilege, and how many users hit them. Pink when above zero. Usually a role to fix, not a person.'),
        lambda g: d.gauge('Activity outside working hours', g, ACT, f'WHERE {nsa} | STATS off = COUNT(*) WHERE stack_uam.time.hour_of_day < 7 OR stack_uam.time.hour_of_day >= 19, total = COUNT(*) '
                          '| EVAL value = CASE(total > 0, TO_DOUBLE(off) / total, 0.0), max = 1.0 | KEEP value, max',
                          color=E_DARKBLUE, label='Activity outside 07:00 to 19:00 UTC', subtitle='share of all actions by people',
                          desc='Share of human activity between 19:00 and 07:00 UTC. Compare with where your users are; a jump deserves a second look.')))
    d.xy('Logins and denied actions over time', G(0, y, 18, EVID_H), ACT,
         f'WHERE event.action == "user_login" OR stack_uam.denied == true | STATS success = COUNT(*) WHERE ({login_ok}), failed = COUNT(*) WHERE (stack_uam.authentication_failed == true), denied = COUNT(*) WHERE (stack_uam.denied == true) BY t = {BUCKET}',
         labels={'success': 'Successful logins', 'failed': 'Failed logins', 'denied': 'Denied actions'}, colors={'success': E_TEAL, 'failed': E_PINK, 'denied': E_ORANGE}, legend_pos='bottom',
         desc='Successful and failed Kibana logins, and actions refused for lack of privilege, per time bucket. Failed logins rising while successes do not point at an attack or a broken SSO.')
    d.table('Failed logins by user and client IP', G(18, y, 12, EVID_H), ACT,
            'WHERE stack_uam.authentication_failed == true | STATS failed = COUNT(*), last_attempt = MAX(@timestamp) BY user = user.name, client_ip = stack_uam.client.ip '
            '| SORT failed DESC | LIMIT 10 | KEEP user, client_ip, failed, last_attempt',
            labels={'user': 'User', 'client_ip': 'Client IP', 'failed': 'Failed', 'last_attempt': 'Last'}, sort=('failed', 'desc'), heat=('failed',), heat_colors=RAMP_RED, dense=True,
            desc='Failed logins grouped by user and originating address.')
    ml_anomalies_table(d, 'Anomalies detected by machine learning', G(30, y, 18, EVID_H),
                       desc='Anomalies (score 10 or more) from the six Stack UAM anomaly detection jobs: failed logins, unusual user activity, rare actions, unusual search volume, rare index access, slow searches. '
                            'Scores above 75 deserve a look in the Anomaly Explorer. Empty until the jobs are created from Machine Learning > Anomaly Detection > Supplied configurations > Stack UAM.')
    y += EVID_H
    # --- 4. Elasticsearch Search Activity
    y = d.section(y, 'Elasticsearch Search Activity: Who makes Elasticsearch work, on which data, and what is slow?', '', collapsed=False)
    y = answers(y, (
        lambda g: d.gauge('Automation share', g, SEARCH, 'STATS auto = COUNT(*) WHERE stack_uam.origination == "kibana_task", total = COUNT(*) | EVAL value = CASE(total > 0, TO_DOUBLE(auto) / total, 0.0), max = 1.0 | KEEP value, max',
                          color=E_DARKBLUE, label='Searches from automation', subtitle='alerting rules, Fleet and other background tasks',
                          desc='Share of searches generated by Kibana background work rather than people. High means the platform cost is driven by automation: review rule intervals and look-back windows before adding hardware.'),
        lambda g: d.metric('Indices queried by people', g, SEARCH, f'{people} | MV_EXPAND stack_uam.search.index | STATS value = COUNT_DISTINCT(stack_uam.search.index)', icon='storage', color=E_TEAL,
                           label='Index patterns people query', subtitle='everything else is a retention candidate', desc='Distinct index patterns searched by people in Kibana over the selected range. Data outside this set is read only by automation, or not at all.'),
        lambda g: d.metric('Slow searches for people', g, SLOW, 'WHERE stack_uam.origination == "kibana" | STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)', icon='clock', color=E_ORANGE, fmt=FMT_NUMBER,
                           secondary_label='people affected', subtitle='slow log entries behind a person in Kibana', desc='Searches that reached the slow log while serving a person in Kibana, and how many people were affected. Needs slow logging enabled on the indices of interest.'),
        lambda g: d.metric('Slow search p95', g, SLOW, 'STATS value = PERCENTILE(stack_uam.search.duration, 95)', fmt=FMT_DURATION_FINE, icon='clock', color=E_PINK, label='Slow search p95',
                           subtitle='95% of logged slow searches finish within', desc='95th percentile duration of searches that reached the slow log. A dashboard with a high p95 needs fewer panels or a narrower default time range.')))
    d.pie('Search load by origin', G(0, y, 10, EVID_H), SEARCH, 'STATS searches = COUNT(*) BY origin = stack_uam.origination | SORT searches DESC',
          desc='kibana: people in Kibana. kibana_task: alerting rules and other background work. api: scripts and applications outside Kibana.')
    d.xy('Searches over time by Kibana application', G(10, y, 22, EVID_H), SEARCH, f'STATS searches = COUNT(*) BY s = stack_uam.application, t = {BUCKET}', series='area_stacked', curve=True,
         labels={'searches': 'Searches'}, desc='Searches per time bucket by Kibana application (dashboards, discover, lens...) or background task name.')
    d.xy('Most queried data (by people)', G(32, y, 16, EVID_H), SEARCH, f'{people} | MV_EXPAND stack_uam.search.index | STATS searches = COUNT(*) BY x = stack_uam.search.index | SORT searches DESC | LIMIT 10',
         series='bar_horizontal', labels={'searches': 'Searches'}, legend=False, value_labels=True, colors={'searches': E_TEAL}, desc='Index patterns most searched by people in Kibana. Data that nobody queries is a retention candidate.')
    y += EVID_H
    # --- 5. Query Analysis
    y = d.section(y, 'Query Analysis: What do the queries actually ask for?', '', collapsed=False)
    y = answers(y, (
        lambda g: d.metric('Analysed requests', g, SEARCH, f'{an} | STATS value = COUNT(*)', fmt=FMT_NUMBER, icon='inspect', color=E_BLUE, label='Requests analysed', subtitle='with a parsable body',
                           desc='Requests whose body could be analysed. Needs emit_request_body on the monitored cluster.'),
        lambda g: d.metric('Distinct fields', g, SEARCH, f'{an} | STATS value = COUNT_DISTINCT(stack_uam.search.fields.all)', icon='aggregate', color=E_TEAL, label='Fields in use', subtitle='referenced by queries, aggregations, sorts',
                           desc='Distinct field names referenced by queries, aggregations, sorts and returned fields. A mapped field absent here may need neither indexing nor doc values.'),
        lambda g: d.metric('Query shapes', g, SEARCH, f'{an} | STATS value = COUNT_DISTINCT(stack_uam.search.shape_id)', icon='branch', color=E_YELLOW, label='Distinct query shapes', subtitle='the same query with other values counts once',
                           desc='Distinct query structures. Few shapes with many requests means dashboards doing the same thing over and over, which caches well; many shapes means ad hoc exploration.'),
        lambda g: d.metric('Expensive clauses', g, SEARCH, 'WHERE stack_uam.search.query_types == "script" OR stack_uam.search.query_types == "script_score" OR stack_uam.search.query_types == "wildcard" OR stack_uam.search.query_types == "regexp" | STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)',
                           icon='editorCodeBlock', color=E_ORANGE, fmt=FMT_NUMBER, secondary_label='users', subtitle='script, wildcard and regexp clauses', desc='Requests using script, script_score, wildcard or regexp clauses, usually the most expensive kinds, and how many users run them.')))
    d.pie('Query clause types', G(0, y, 14, EVID_H), SEARCH, f'{an} | MV_EXPAND stack_uam.search.query_types | STATS requests = COUNT(*) BY stack_uam.search.query_types | SORT requests DESC | LIMIT 30', shape='treemap',
          desc='Query DSL clause types across analysed requests. Wildcard, regexp and script clauses are the expensive ones.')
    d.xy('Fields filtered on', G(14, y, 17, EVID_H), SEARCH, f'{an} | MV_EXPAND stack_uam.search.fields.query | STATS requests = COUNT(*) BY x = stack_uam.search.fields.query | SORT requests DESC | LIMIT 10', series='bar_horizontal',
         labels={'requests': 'Requests'}, legend=False, value_labels=True, colors={'requests': BLUE}, desc='Fields used in query clauses (term, match, range, exists, wildcard...), by number of requests. These need to be indexed.')
    d.xy('Fields aggregated on', G(31, y, 17, EVID_H), SEARCH, f'{an} | MV_EXPAND stack_uam.search.fields.aggregation | STATS requests = COUNT(*) BY x = stack_uam.search.fields.aggregation | SORT requests DESC | LIMIT 10', series='bar_horizontal',
         labels={'requests': 'Requests'}, legend=False, value_labels=True, colors={'requests': TEAL}, desc='Fields used by aggregations (terms, date_histogram, cardinality, sum...), by number of requests. These need doc values.')
    y += EVID_H
    # --- 6. Kibana Requests to Elasticsearch
    y = d.section(y, 'Kibana Requests to Elasticsearch: One click in Kibana, how many searches, and which dashboards cost the most?', '', collapsed=False)
    y = answers(y, (
        lambda g: d.metric('Kibana requests', g, REQ, 'STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)', fmt=FMT_NUMBER, icon='kibana', color=E_PINK, label='Kibana requests', secondary_label='people',
                           subtitle='distinct request ids', desc='Distinct Kibana request ids in the selected range and the people behind them.'),
        lambda g: d.metric('Searches per request', g, REQ, 'WHERE stack_uam.request.es_search_count > 0 | STATS value = AVG(stack_uam.request.es_search_count), secondary = MAX(stack_uam.request.es_search_count)', fmt=FMT_DEC1, icon='aggregate', color=E_TEAL,
                           secondary_label='max', subtitle='Elasticsearch searches one Kibana request fans out into', desc='Average and maximum number of Elasticsearch searches a single Kibana request triggers. A dashboard with many panels triggers many.'),
        lambda g: d.metric('Largest time window', g, REQ, 'STATS value = MAX(stack_uam.request.max_time_window_ms)', fmt=FMT_DURATION_MS, icon='calendar', color=E_YELLOW, label='Widest time window asked for',
                           subtitle='by any Kibana request', desc='Widest query time range asked for by a Kibana request. A huge value means a dashboard scanning history by default.'),
        lambda g: d.gauge('Correlated with searches', g, REQ, 'STATS c = COUNT(*) WHERE (stack_uam.request.es_search_count > 0 AND stack_uam.request.kibana_event_count > 0), total = COUNT(*) | EVAL value = CASE(total > 0, TO_DOUBLE(c) / total, 0.0), max = 1.0 | KEEP value, max',
                          color=E_BLUE, label='Requests correlated end to end', subtitle='with both a Kibana and an Elasticsearch side', desc='Share of requests that have both a Kibana audit side and Elasticsearch searches. Low when one of the audit logs is missing for part of the period.')))
    d.xy('Elasticsearch searches over time by Kibana resource', G(0, y, 22, EVID_H), REQ,
         f'WHERE stack_uam.request.primary_resource.title IS NOT NULL | STATS searches = SUM(stack_uam.request.es_search_count) BY s = stack_uam.request.primary_resource.title, t = {BUCKET}', series='area_stacked', curve=True,
         labels={'searches': 'Searches'}, desc='Searches per time bucket, split by the Kibana dashboard or visualization behind the request.')
    d.table('Kibana resources by Elasticsearch load', G(22, y, 26, EVID_H), REQ,
            'WHERE stack_uam.request.primary_resource.title IS NOT NULL | STATS searches = SUM(stack_uam.request.es_search_count), requests = COUNT(*), users = COUNT_DISTINCT(user.name), '
            'per_request = AVG(stack_uam.request.es_search_count), largest_window = MAX(stack_uam.request.max_time_window_ms) '
            'BY resource = stack_uam.request.primary_resource.title | SORT searches DESC | LIMIT 10 | KEEP resource, searches, requests, per_request, users, largest_window',
            labels={'resource': 'Resource', 'searches': 'Searches', 'requests': 'Requests', 'per_request': 'Searches / request', 'users': 'Users', 'largest_window': 'Largest window'},
            formats={'largest_window': FMT_DURATION_MS, 'per_request': FMT_DEC1}, sort=('searches', 'desc'), heat=('searches', 'per_request'), dense=True,
            desc='The ten dashboards and visualizations that caused the most Elasticsearch searches, with the fan-out per request and the widest time window they asked for. Fewer panels and narrower default windows are the levers.')
    return d


# ============================================================================== 1. Kibana Activity Overview
def build_overview(nav):
    d = Dash('overview', '[Stack UAM] Kibana Activity Overview',
             'Who is using Kibana, what they do, when and from where. Built with ES|QL from Kibana audit events normalised by the Stack UAM integration.',
             [DS[ACT]], controls=[('stack_uam.deployment', 'Deployment'), ('kibana.space_id', 'Space'), ('user.name', 'User'), ('user.roles', 'Role'), ('stack_uam.domain', 'Resource domain'), ('stack_uam.resource.type_label', 'Resource type')])
    y = hero(d, nav, 'Kibana Activity Overview',
             intro='**What is actually happening in Kibana?** Every action that touched a dashboard, rule, space or data view.',
             pillars=[('People', 'Who, how often, from where and at what hours?'), ('Actions', 'Read, create, change, delete'),
                      ('Resources', 'What gets used, and by how many people?'), ('Access', 'Denied actions and failed logins')],
             blurb='Every action a person (or service account) takes in Kibana, as recorded by the Kibana audit log: opening dashboards, editing visualizations, running rules, '
             'changing spaces, logging in. Kibana internals (saved object `find` calls, point in time handling, HTTP request noise) are filtered out so that what remains is human activity.',
             answers=['Who uses Kibana, how often, from where and at what hours?',
                      'What are they doing: reading, creating, changing or deleting, and which kinds of resources are involved?',
                      'Which dashboards, data views, rules and other resources are actually used, and by how many people?',
                      'Who is being refused (denied actions), who fails to log in, and how is work spread across deployments and spaces?'],
             source='`stack_uam.kibana_activity`, a transform over the Kibana audit log (`kibana.audit`) that normalises every event into actor, operation, resource domain, resource type and resource name.',
             tips='Every panel follows the time picker and the controls above (deployment, space, user, role, resource domain and type). Pink tiles mean a risk indicator is above zero. '
                  'Click a value in a chart to filter the whole dashboard by it; hover the info icon on a panel for what exactly it counts.')
    y = headline(d, y, [
        dict(name='Active users', color=E_PINK, index=ACT, measure='COUNT_DISTINCT(user.name)', unit='distinct user names', desc='Distinct user names seen in Kibana audit events.'),
        dict(name='Sessions', color=E_YELLOW, index=ACT, measure='COUNT_DISTINCT(kibana.session_id)', unit='distinct Kibana sessions', desc='Distinct Kibana sessions (a login, until logout or expiry).'),
        dict(name='Events', color=E_TEAL, index=ACT, measure='COUNT(*)', fmt=FMT_NUMBER, unit='audit events', desc='Audit events after excluding Kibana internals (find, point in time, http_request).')],
        lambda g: d.pie('What is being used', g, ACT, 'STATS events = COUNT(*) BY stack_uam.domain, stack_uam.resource.type_label | SORT events DESC | LIMIT 60', shape='treemap',
                        desc='Events by resource domain and resource type. Larger boxes are busier resource types.'))
    for (x, w), add in zip(tile_row(5), (
        lambda g: d.metric('Resources touched', g, ACT, 'STATS value = COUNT_DISTINCT(stack_uam.resource.id)', icon='documents', subtitle='saved objects, rules, connectors, cases, spaces',
                           desc='Distinct saved objects, rules, connectors, cases, spaces... that were viewed or changed.'),
        lambda g: d.metric('Writes', g, ACT, 'WHERE stack_uam.write == true | STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)', icon='pencil', color=YELLOW,
                           secondary_label='users writing', subtitle='creations, changes and deletions', desc='Creations, changes and deletions. Secondary: how many users made changes.'),
        lambda g: d.metric('Denied actions', g, ACT, 'WHERE stack_uam.denied == true | STATS value = COUNT(*)', icon='lock', palette=DENIED_PAL, subtitle='refused for lack of privilege',
                           desc='Actions refused because the user lacked privileges (event.outcome failure on a database or iam event). Pink when above zero.'),
        lambda g: d.metric('Failed logins', g, ACT, 'WHERE stack_uam.authentication_failed == true | STATS value = COUNT(*)', icon='alert', palette=DENIED_PAL, subtitle='Kibana login attempts that failed',
                           desc='Failed user_login events. Pink when above zero.'),
        lambda g: d.metric('Service account actions', g, ACT, 'WHERE stack_uam.actor.type == "service_account" | STATS value = COUNT(*)', icon='gear', fmt=FMT_NUMBER, subtitle='by Kibana itself, not people',
                           desc='Events performed by Kibana workloads or service accounts rather than people.'))):
        add(G(x, y, w, ROW_H))
    y += ROW_H
    y = d.section(y, 'Activity', 'How busy is Kibana over time, and what kind of work is it: reading, creating, changing or deleting?',
                  action='**Spot the patterns.** A burst of deletions or changes is worth a look in the Saved Objects dashboard; a drop in access means a team stopped using something.')
    d.xy('Activity over time by operation', G(0, y, 48, 12), ACT, f'STATS events = COUNT(*) BY s = stack_uam.operation, t = {BUCKET}', series='area_stacked', curve=True,
         labels={'events': 'Events'}, desc='Audit events per time bucket, split by the normalised operation (access, creation, change, deletion, authentication).')
    y += 12
    y = d.section(y, 'People', 'Who are the heaviest users, how many sessions do they open, and who is making changes or being denied?',
                  action='**Find your champions and your risks.** Heavy users are the ones to involve before a change; users with denied actions need a role fix, not a reprimand.')
    d.table('Top users', G(0, y, 28, 14), ACT,
            'STATS events = COUNT(*), sessions = COUNT_DISTINCT(kibana.session_id), resources = COUNT_DISTINCT(stack_uam.resource.id), '
            'writes = COUNT(*) WHERE (stack_uam.write == true), denied = COUNT(*) WHERE (stack_uam.denied == true), spaces = COUNT_DISTINCT(kibana.space_id), last_seen = MAX(@timestamp) BY user = user.name '
            '| SORT events DESC | LIMIT 100 | KEEP user, events, sessions, resources, writes, denied, spaces, last_seen',
            labels={'user': 'User', 'events': 'Events', 'sessions': 'Sessions', 'resources': 'Resources', 'writes': 'Writes', 'denied': 'Denied', 'spaces': 'Spaces', 'last_seen': 'Last seen'},
            sort=('events', 'desc'), heat=('events', 'writes'), desc='One row per user. Events and writes are shaded relative to the busiest user; denied counts refused actions.')
    d.xy('Users by sessions', G(28, y, 20, 14), ACT, 'STATS sessions = COUNT_DISTINCT(kibana.session_id), events = COUNT(*) BY x = user.name | SORT sessions DESC | LIMIT 12 | KEEP x, sessions',
         series='bar_horizontal', labels={'sessions': 'Sessions'}, legend=False, value_labels=True, colors={'sessions': TEAL},
         desc='The twelve users with the most distinct Kibana sessions in the period.')
    y += 14
    y = d.section(y, 'Resources', 'Which dashboards, data views, rules and other resources are actually used, and by how many people?',
                  action='**Promote shared assets.** A resource used by many people deserves an owner and a review cadence; one used by a single person is a personal tool.')
    d.table('Most used resources', G(0, y, 48, 14), ACT,
            'WHERE stack_uam.resource.title IS NOT NULL | STATS events = COUNT(*), users = COUNT_DISTINCT(user.name), sessions = COUNT_DISTINCT(kibana.session_id), last_used = MAX(@timestamp) '
            'BY type = stack_uam.resource.type_label, resource = stack_uam.resource.title | SORT events DESC | LIMIT 100 | KEEP type, resource, events, users, sessions, last_used',
            labels={'type': 'Type', 'resource': 'Resource', 'events': 'Events', 'users': 'Users', 'sessions': 'Sessions', 'last_used': 'Last used'}, sort=('events', 'desc'), heat=('events', 'users'),
            desc='Resources by name (from kibana.saved_object.name or the audit message). Users tells you how widely shared a resource is.')
    y += 14
    y = d.section(y, 'When and where', 'What are the working hours of your Kibana users, and from which locations do they connect?', watch='Hours are UTC.',
                  action='**Check expectations.** Activity outside working hours or from unexpected locations deserves a second look.')
    d.heatmap('Activity by hour of day and day of week (UTC)', G(0, y, 24, 12), ACT,
              'WHERE stack_uam.time.hour_of_day IS NOT NULL | STATS sessions = COUNT_DISTINCT(kibana.session_id) BY stack_uam.time.hour_of_day, stack_uam.time.day_of_week_num, stack_uam.time.day_of_week '
              '| EVAL hour = CONCAT(CASE(stack_uam.time.hour_of_day < 10, "0", ""), TO_STRING(stack_uam.time.hour_of_day)), day = CONCAT(TO_STRING(stack_uam.time.day_of_week_num), " ", stack_uam.time.day_of_week) '
              '| KEEP sessions, hour, day | SORT day ASC, hour ASC', desc='Distinct sessions per hour (UTC) and weekday. Dark cells are the busy hours.')
    d.map('Where users connect from', G(24, y, 24, 12), 'client.geo.location', {'type': 'cardinality', 'field': 'user.name'},
          desc='Client locations resolved from the first X-Forwarded-For address (or client.ip). Circle size: distinct users.')
    y += 12
    y = d.section(y, 'Deployments, spaces and security', 'How is work spread across deployments and spaces, and who is being refused?',
                  action='**Fix access.** Repeated denied attempts on one resource usually mean a missing role or a misconfigured integration, not an attacker.')
    d.table('Deployments', G(0, y, 12, 12), ACT, 'STATS events = COUNT(*), users = COUNT_DISTINCT(user.name), sessions = COUNT_DISTINCT(kibana.session_id) BY deployment = stack_uam.deployment | SORT events DESC | LIMIT 50 | KEEP deployment, events, users, sessions',
            labels={'deployment': 'Deployment', 'events': 'Events', 'users': 'Users', 'sessions': 'Sessions'}, sort=('events', 'desc'), heat=('events',), dense=True,
            desc='Activity per monitored deployment (Elastic Cloud deployment id, or cluster name / Kibana host elsewhere). Use the Deployment control to focus on one.')
    d.table('Spaces', G(12, y, 12, 12), ACT, 'STATS events = COUNT(*), users = COUNT_DISTINCT(user.name), resources = COUNT_DISTINCT(stack_uam.resource.id) BY space = kibana.space_id | SORT events DESC | LIMIT 50 | KEEP space, events, users, resources',
            labels={'space': 'Space', 'events': 'Events', 'users': 'Users', 'resources': 'Resources'}, sort=('events', 'desc'), heat=('events',), desc='Activity per Kibana space.')
    d.table('Denied actions by user and resource', G(24, y, 24, 12), ACT,
            'WHERE stack_uam.denied == true | STATS attempts = COUNT(*), last_attempt = MAX(@timestamp) BY user = user.name, action = event.action, type = stack_uam.resource.type_label, resource = stack_uam.resource.title '
            '| SORT attempts DESC | LIMIT 100 | KEEP user, action, type, resource, attempts, last_attempt',
            labels={'user': 'User', 'action': 'Action', 'type': 'Type', 'resource': 'Resource', 'attempts': 'Attempts', 'last_attempt': 'Last attempt'}, sort=('attempts', 'desc'), heat=('attempts',), heat_colors=RAMP_RED,
            desc='Who tried to do what without the privilege to do it. Repeated attempts on the same resource may indicate a missing role or a misbehaving integration.')
    y += 12
    y = d.section(y, 'Action catalogue', 'Every Kibana audit action seen in the period with its outcome.',
                  action='**Look it up.** Unfamiliar actions are explained in the Kibana audit events reference.')
    d.table('All audit actions', G(0, y, 48, 14), ACT,
            'STATS events = COUNT(*), users = COUNT_DISTINCT(user.name), last_seen = MAX(@timestamp) BY domain = stack_uam.domain, action = event.action, outcome = event.outcome '
            '| SORT events DESC | LIMIT 300 | KEEP domain, action, outcome, events, users, last_seen',
            labels={'domain': 'Domain', 'action': 'Action', 'outcome': 'Outcome', 'events': 'Events', 'users': 'Users', 'last_seen': 'Last seen'}, sort=('events', 'desc'), dense=True,
            desc='The full catalogue of Kibana audit actions seen in the period, with their outcome. See the Kibana audit events reference for the meaning of each action.')
    return d


# ============================================================================== 2. Saved Objects
def build_saved_objects(nav):
    so_cond = 'stack_uam.domain == "saved_object"'
    dash_cond = f'{so_cond} AND kibana.saved_object.type == "dashboard" AND stack_uam.operation == "access"'
    dv_cond = f'{so_cond} AND kibana.saved_object.type == "index-pattern" AND stack_uam.operation == "access"'
    so, dash_views = f'WHERE {so_cond}', f'WHERE {dash_cond}'
    d = Dash('saved_objects', '[Stack UAM] Saved Objects',
             'Dashboards, visualizations, data views and other saved objects: which ones matter, who changes them and what is unused. Names come from the Kibana audit event (Kibana 8.18 / 9.0+).',
             [DS[ACT]], controls=[('stack_uam.deployment', 'Deployment'), ('kibana.space_id', 'Space'), ('user.name', 'User'), ('kibana.saved_object.type', 'Object type'), ('stack_uam.resource.title', 'Object')])
    y = hero(d, nav, 'Saved Objects',
             intro='**Which content earns its keep?** Dashboards, visualizations and data views measured by who interacts with them.',
             pillars=[('Audience', 'Distinct viewers per dashboard'), ('Shelfware', 'Single-viewer and never-opened objects'),
                      ('Changes', 'Who changed what, and when'), ('Spaces', 'Where content lives and where it is shared')],
             blurb='The content people build and consume in Kibana: dashboards, visualizations, data views, saved searches, maps and the rest. The Kibana audit log records every read and '
             'every write of a saved object with its name (Kibana 8.18 / 9.0 and later), which makes it possible to measure content by what it is called rather than by an id.',
             answers=['Which dashboards are viewed, by how many distinct people, and which ones have a single viewer or none at all?',
                      'Which data views are actually used by visualizations, Discover and Lens?',
                      'Who creates, changes and deletes content, and what did they touch recently?',
                      'How is content spread across spaces, and which objects are shared between spaces?'],
             source='`stack_uam.kibana_activity` events in the `saved_object` domain, keyed by `kibana.saved_object.type` and `kibana.saved_object.name`.',
             tips='Use the *Object type* and *Object* controls to focus on one kind of content or one dashboard. "Single-viewer dashboards" and "Objects without a name" are the clean-up candidates. '
                  'Views count audit events, sessions count distinct Kibana sessions, users count distinct people.')
    y = headline(d, y, [
        dict(name='Dashboards viewed', color=E_PINK, index=ACT, measure='COUNT_DISTINCT(kibana.saved_object.id)', cond=dash_cond, unit='distinct dashboards opened', desc='Distinct dashboards opened.'),
        dict(name='Dashboard views', color=E_YELLOW, index=ACT, measure='COUNT(*)', cond=dash_cond, fmt=FMT_NUMBER, unit='dashboard opens', desc='Dashboard views (saved_object_get / resolve events).'),
        dict(name='Data views used', color=E_TEAL, index=ACT, measure='COUNT_DISTINCT(kibana.saved_object.id)', cond=dv_cond, unit='distinct data views read', desc='Distinct data views read by visualizations, Discover or Lens.')],
        lambda g: d.pie('Content read by type', g, ACT, f'{so} AND stack_uam.operation == "access" | STATS sessions = COUNT_DISTINCT(kibana.session_id) BY stack_uam.resource.type_label | SORT sessions DESC | LIMIT 20', shape='treemap',
                        desc='Distinct sessions reading each kind of saved object. Larger boxes are the content types people actually open.'))
    for (x, w), add in zip(tile_row(5), (
        lambda g: d.metric('Single-viewer dashboards', g, ACT, f'{dash_views} | STATS users = COUNT_DISTINCT(user.name) BY kibana.saved_object.id | WHERE users == 1 | STATS value = COUNT(*)',
                           icon='user', color=YELLOW, subtitle='opened by exactly one person', desc='Dashboards viewed by exactly one person: candidates for review or clean-up.'),
        lambda g: d.metric('Objects created', g, ACT, f'{so} AND stack_uam.operation == "creation" | STATS value = COUNT(*)', icon='plusInCircle', color=GREEN, subtitle='saved objects created', desc='saved_object_create events.'),
        lambda g: d.metric('Objects changed', g, ACT, f'{so} AND stack_uam.operation == "change" | STATS value = COUNT(*)', icon='pencil', color=YELLOW, subtitle='updates and space changes', desc='Updates, bulk updates and space changes.'),
        lambda g: d.metric('Objects deleted', g, ACT, f'{so} AND stack_uam.operation == "deletion" | STATS value = COUNT(*)', icon='trash', palette=DENIED_PAL, subtitle='saved objects deleted', desc='saved_object_delete events. Pink when above zero.'),
        lambda g: d.metric('Objects without a name', g, ACT, f'{so} AND stack_uam.resource.has_name == false | STATS value = COUNT_DISTINCT(kibana.saved_object.id)', icon='questionInCircle', color=GREY,
                           subtitle='shown by id only', desc='Objects whose audit events carry no name (older Kibana, or object types without a title). They appear by id.'))):
        add(G(x, y, w, ROW_H))
    y += ROW_H
    y = d.section(y, 'Usage over time', 'When are dashboards and data views used, and when does content get created, changed or deleted?',
                  action='**Correlate.** A drop in dashboard sessions right after a burst of changes points at a broken edit.')
    d.xy('Object access over time by type', G(0, y, 24, 12), ACT, f'{so} AND stack_uam.operation == "access" | STATS sessions = COUNT_DISTINCT(kibana.session_id) BY s = stack_uam.resource.type_label, t = {BUCKET}',
         series='line', curve=True, labels={'sessions': 'Sessions'}, desc='Distinct sessions reading each saved object type per time bucket.')
    d.xy('Creations, changes and deletions over time', G(24, y, 24, 12), ACT, f'{so} AND stack_uam.write == true | STATS events = COUNT(*) BY s = stack_uam.operation, t = {BUCKET}',
         labels={'events': 'Events'}, desc='Write operations per time bucket.')
    y += 12
    y = d.section(y, 'Dashboards', 'Which dashboards are the most viewed and the most widely shared?',
                  action='**Separate team assets from personal tools.** Many users means shared value worth an owner; many views but one user is a personal tool that belongs in a personal space.')
    d.table('Most viewed dashboards', G(0, y, 28, 14), ACT,
            f'{dash_views} | STATS views = COUNT(*), users = COUNT_DISTINCT(user.name), sessions = COUNT_DISTINCT(kibana.session_id), spaces = COUNT_DISTINCT(kibana.space_id), last_viewed = MAX(@timestamp) BY dashboard = stack_uam.resource.title '
            '| SORT views DESC | LIMIT 100 | KEEP dashboard, views, users, sessions, spaces, last_viewed',
            labels={'dashboard': 'Dashboard', 'views': 'Views', 'users': 'Users', 'sessions': 'Sessions', 'spaces': 'Spaces', 'last_viewed': 'Last viewed'}, sort=('views', 'desc'), heat=('views', 'users'),
            desc='Dashboard views (saved_object_get / resolve) by dashboard name.')
    d.xy('Dashboards by distinct viewers', G(28, y, 20, 14), ACT, f'{dash_views} | STATS users = COUNT_DISTINCT(user.name) BY x = stack_uam.resource.title | SORT users DESC | LIMIT 12',
         series='bar_horizontal', labels={'users': 'Users'}, legend=False, value_labels=True, colors={'users': BLUE}, desc='The dashboards with the widest audience.')
    y += 14
    y = d.section(y, 'Data views', 'Which data views feed the visualizations people look at?',
                  action='**Tidy up.** Data views nobody reads can be removed; heavily used ones deserve field formatting and runtime field review.')
    d.table('Most used data views', G(0, y, 48, 14), ACT,
            f'{so} AND kibana.saved_object.type == "index-pattern" AND stack_uam.operation == "access" | STATS uses = COUNT(*), users = COUNT_DISTINCT(user.name), sessions = COUNT_DISTINCT(kibana.session_id), last_used = MAX(@timestamp) BY data_view = stack_uam.resource.title '
            '| SORT uses DESC | LIMIT 100 | KEEP data_view, uses, users, sessions, last_used',
            labels={'data_view': 'Data view', 'uses': 'Uses', 'users': 'Users', 'sessions': 'Sessions', 'last_used': 'Last used'}, sort=('uses', 'desc'), heat=('uses',),
            desc='Data views by name with the number of reads, users and sessions.')
    y += 14
    y = d.section(y, 'Changes', 'What changed recently, who changed it, and which object types are written most?',
                  action='**Audit changes.** This is the change log to open when a dashboard looks different from yesterday.')
    d.table('Recently created, changed or deleted', G(0, y, 32, 14), ACT,
            f'{so} AND stack_uam.write == true | STATS when = MAX(@timestamp), events = COUNT(*) BY type = stack_uam.resource.type_label, object = stack_uam.resource.title, action = event.action, user = user.name, space = kibana.space_id '
            '| SORT when DESC | LIMIT 200 | KEEP when, type, object, action, user, space, events',
            labels={'when': 'When', 'type': 'Type', 'object': 'Object', 'action': 'Action', 'user': 'User', 'space': 'Space', 'events': 'Events'}, sort=('when', 'desc'), dense=True,
            desc='A change log of saved objects built from the audit trail.')
    d.pie('Writes by object type and operation', G(32, y, 16, 14), ACT, f'{so} AND stack_uam.write == true | STATS events = COUNT(*) BY stack_uam.resource.type_label, stack_uam.operation | SORT events DESC | LIMIT 40',
          shape='mosaic', desc='Object types (rows) by operation (columns). Wide columns are the most edited types.')
    y += 14
    y = d.section(y, 'Spaces and sharing', 'Where does each dashboard live, and which objects have been shared to other spaces?',
                  action='**Keep spaces meaningful.** An object shared to many spaces may belong in a common space instead.')
    d.table('Dashboards by space', G(0, y, 24, 12), ACT,
            f'{dash_views} | STATS views = COUNT(*), users = COUNT_DISTINCT(user.name) BY space = kibana.space_id, dashboard = stack_uam.resource.title '
            '| SORT views DESC | LIMIT 200 | KEEP space, dashboard, views, users', labels={'space': 'Space', 'dashboard': 'Dashboard', 'views': 'Views', 'users': 'Users'}, sort=('views', 'desc'), heat=('views',),
            desc='Dashboard views per space.')
    d.table('Objects shared between spaces', G(24, y, 24, 12), ACT,
            'WHERE event.action == "saved_object_update_objects_spaces" | MV_EXPAND kibana.add_to_spaces | STATS events = COUNT(*), when = MAX(@timestamp) BY object = stack_uam.resource.title, shared_to = kibana.add_to_spaces, user = user.name '
            '| SORT when DESC | LIMIT 100 | KEEP object, shared_to, user, events, when',
            labels={'object': 'Object', 'shared_to': 'Shared to', 'user': 'User', 'events': 'Events', 'when': 'When'}, sort=('when', 'desc'), desc='saved_object_update_objects_spaces events: which object was shared to which space and by whom.')
    return d


# ============================================================================== 3. Authentication and Sessions
def build_auth(nav):
    au = 'WHERE event.category == "authentication"'
    login_ok = 'event.action == "user_login" AND event.outcome == "success"'
    login_ko = 'event.action == "user_login" AND event.outcome == "failure"'
    d = Dash('authentication', '[Stack UAM] Authentication and Sessions', 'Who logs in to Kibana, how (provider, realm), from where, and who fails. Built from the Kibana audit authentication category.',
             [DS[ACT]], controls=[('stack_uam.deployment', 'Deployment'), ('user.name', 'User'), ('kibana.authentication_provider', 'Provider'), ('kibana.authentication_realm', 'Realm')])
    y = hero(d, nav, 'Authentication and Sessions',
             intro='**Who gets in, how, and who does not.** Logins, failures, providers and locations from the Kibana audit log.',
             pillars=[('Logins', 'Successes and the people behind them'), ('Failures', 'Brute force, broken SSO or a forgotten password'),
                      ('Providers', 'Basic, SAML, OIDC, token and the realms behind them'), ('Where', 'Client addresses and countries')],
             blurb='How people get into Kibana: successful and failed logins, logouts and the automatic clean-up of expired sessions, with the authentication provider (basic, SAML, OIDC, token...), '
             'the Elasticsearch realm, the client address and its location.',
             answers=['Are failed logins growing, and do they come from a few addresses (brute force, credential stuffing) or from many users (password change, broken SSO)?',
                      'Which accounts never manage to log in, and which service accounts or integrations keep failing?',
                      'Which providers and realms are actually used, and is anyone still using the one you planned to retire?',
                      'From where and when do people log in, and does that match the working hours and locations you expect?'],
             source='`stack_uam.kibana_activity` events in the `authentication` and `session` domains (`user_login`, `user_logout`, `session_cleanup`), with `kibana.authentication_*` and `client.*` fields.',
             tips='The failure share tile turns pink when more than half of the login attempts fail. Use the *User*, *Provider* and *Realm* controls to isolate one path into Kibana. '
                  'The map and the country table use the first `X-Forwarded-For` address when Kibana sits behind a proxy.')
    y = headline(d, y, [
        dict(name='Successful logins', color=E_TEAL, index=ACT, measure='COUNT(*)', cond=login_ok, unit='user_login events that succeeded', desc='user_login events with outcome success.'),
        dict(name='Failed logins', color=E_PINK, index=ACT, measure='COUNT(*)', cond=login_ko, unit='user_login events that failed', desc='user_login events with outcome failure.'),
        dict(name='People logging in', color=E_YELLOW, index=ACT, measure='COUNT_DISTINCT(user.name)', cond=login_ok, unit='distinct users with a successful login', desc='Distinct users who logged in successfully.')],
        lambda g: d.pie('Authentication providers', g, ACT, f'WHERE {login_ok} | STATS logins = COUNT(*) BY provider = kibana.authentication_provider | SORT logins DESC | LIMIT 10',
                        desc='Successful logins by Kibana authentication provider (basic, SAML, OIDC, token...).'))
    for (x, w), add in zip(tile_row(4), (
        lambda g: d.gauge('Failure rate', g, ACT, f'WHERE event.action == "user_login" | STATS failed = COUNT(*) WHERE (event.outcome == "failure"), total = COUNT(*) | EVAL value = CASE(total > 0, TO_DOUBLE(failed) / total, 0.0), max = 1.0 | KEEP value, max',
                          desc='Share of login attempts that failed.', label='Failed share of logins', subtitle='of all login attempts', color=E_BLUE),
        lambda g: d.metric('Logouts', g, ACT, 'WHERE event.action == "user_logout" | STATS value = COUNT(*)', icon='exit', subtitle='explicit sign-outs', desc='Explicit user_logout events.'),
        lambda g: d.metric('Sessions cleaned up', g, ACT, 'WHERE event.action == "session_cleanup" | STATS value = COUNT(*)', icon='broom', subtitle='expired or invalid sessions removed by Kibana',
                           desc='Sessions removed by Kibana because they expired or were invalid.'),
        lambda g: d.metric('Client IPs', g, ACT, f'{au} | STATS value = COUNT_DISTINCT(stack_uam.client.ip)', icon='globe', subtitle='distinct addresses on authentication events', desc='Distinct client addresses on authentication events.'))):
        add(G(x, y, w, ROW_H))
    y += ROW_H
    y = d.section(y, 'Trends', 'Are failed logins growing? Do logins follow the working day?',
                  action='**React to spikes.** Failed logins that rise while successes do not point at an attack or a broken SSO.')
    d.xy('Logins over time by outcome', G(0, y, 48, 12), ACT, f'WHERE event.action == "user_login" | STATS success = COUNT(*) WHERE (event.outcome == "success"), failure = COUNT(*) WHERE (event.outcome == "failure") BY t = {BUCKET}',
         labels={'success': 'Successful', 'failure': 'Failed'}, colors={'success': E_TEAL, 'failure': E_PINK}, desc='Successful and failed logins per time bucket.')
    y += 12
    y = d.section(y, 'Failures', 'Who fails to log in, from where, and how often?',
                  action='**Triage.** One user from many addresses is credential stuffing; many users from one address is a proxy or a broken integration; one user, one address, many failures is a forgotten password.')
    d.table('Failed logins by user and client IP', G(0, y, 24, 14), ACT,
            f'WHERE {login_ko} | STATS failed = COUNT(*), first_attempt = MIN(@timestamp), last_attempt = MAX(@timestamp) BY user = user.name, client_ip = stack_uam.client.ip, country = client.geo.country_name '
            '| SORT failed DESC | LIMIT 200 | KEEP user, client_ip, country, failed, first_attempt, last_attempt',
            labels={'user': 'User', 'client_ip': 'Client IP', 'country': 'Country', 'failed': 'Failed attempts', 'first_attempt': 'First', 'last_attempt': 'Last'}, sort=('failed', 'desc'), heat=('failed',), heat_colors=RAMP_RED,
            desc='Failed logins grouped by user and originating address.')
    d.xy('Failed logins by user', G(24, y, 12, 14), ACT, f'WHERE {login_ko} | STATS failed = COUNT(*) BY x = user.name | SORT failed DESC | LIMIT 10', series='bar_horizontal',
         labels={'failed': 'Failed'}, legend=False, value_labels=True, colors={'failed': RED}, desc='Users with the most failed logins.')
    d.xy('Failed logins by client IP', G(36, y, 12, 14), ACT, f'WHERE {login_ko} | STATS failed = COUNT(*) BY x = TO_STRING(stack_uam.client.ip) | SORT failed DESC | LIMIT 10', series='bar_horizontal',
         labels={'failed': 'Failed'}, legend=False, value_labels=True, colors={'failed': PINK}, desc='Client addresses with the most failed logins.')
    y += 14
    y = d.section(y, 'How people authenticate', 'Which realms carry the logins, and what does each user look like?',
                  action='**Retire legacy paths.** Anyone still on the provider or realm you planned to switch off shows up here.')
    d.pie('Authentication realms', G(0, y, 16, 14), ACT, f'WHERE {login_ok} | STATS logins = COUNT(*) BY realm = kibana.authentication_realm | SORT logins DESC | LIMIT 10',
          desc='Successful logins by Elasticsearch realm.')
    d.table('Users', G(16, y, 32, 14), ACT,
            f'{au} | STATS logins = COUNT(*) WHERE ({login_ok}), failed = COUNT(*) WHERE ({login_ko}), sessions = COUNT_DISTINCT(kibana.session_id), client_ips = COUNT_DISTINCT(stack_uam.client.ip), '
            f'provider = VALUES(kibana.authentication_provider), last_login = MAX(@timestamp) WHERE ({login_ok}) BY user = user.name '
            '| SORT logins DESC | LIMIT 200 | KEEP user, logins, failed, sessions, client_ips, provider, last_login',
            labels={'user': 'User', 'logins': 'Logins', 'failed': 'Failed', 'sessions': 'Sessions', 'client_ips': 'Client IPs', 'provider': 'Provider', 'last_login': 'Last login'}, sort=('logins', 'desc'), heat=('logins',),
            desc='One row per user with logins, failures, sessions, distinct addresses and the providers used.')
    y += 14
    y = d.section(y, 'Where', 'Where do logins come from?', watch='Behind a proxy the first X-Forwarded-For address is used.',
                  action='**Check locations** against where your users actually are; unexpected countries or many addresses for one user are worth a look.')
    d.map('Login locations', G(0, y, 24, 12), 'client.geo.location', {'type': 'cardinality', 'field': 'user.name'}, query='event.action : "user_login"',
          desc='Locations of login attempts (GeoIP of the client address). Circle size: distinct users.')
    d.table('Client addresses', G(24, y, 24, 12), ACT,
            f'{au} | WHERE stack_uam.client.ip IS NOT NULL | STATS logins = COUNT(*) WHERE ({login_ok}), failed = COUNT(*) WHERE ({login_ko}), users = COUNT_DISTINCT(user.name) BY client_ip = stack_uam.client.ip, country = client.geo.country_name, city = client.geo.city_name '
            '| SORT logins DESC | LIMIT 200 | KEEP client_ip, country, city, users, logins, failed',
            labels={'client_ip': 'Client IP', 'country': 'Country', 'city': 'City', 'users': 'Users', 'logins': 'Logins', 'failed': 'Failed'}, sort=('logins', 'desc'), dense=True,
            desc='Authentication activity per client address with its GeoIP location.')
    return d


# ============================================================================== 4. Elasticsearch Search Activity
def build_search(nav):
    d = Dash('search', '[Stack UAM] Elasticsearch Search Activity',
             'Search requests recorded in the Elasticsearch audit log, attributed to Kibana applications and background tasks through the X-Opaque-Id, plus search slow logs.',
             [DS[SEARCH], DS[SLOW]], controls=[('stack_uam.deployment', 'Deployment'), ('user.name', 'User'), ('stack_uam.search.index', 'Index'), ('stack_uam.application', 'Kibana application'), ('stack_uam.origination', 'Origin'), ('stack_uam.search.date_range.reach', 'Reaches back')])
    y = hero(d, nav, 'Elasticsearch Search Activity',
             intro='**Who is making Elasticsearch work, and on what?** Every audited search tied to the person, Kibana application or background task that issued it.',
             pillars=[('Origin', 'People, automation or direct API clients'), ('Indices', 'What is searched, and how far back'),
                      ('Dashboards', 'The named Kibana resources behind the load'), ('Slow log and tiers', 'What is slow, and which tier served it')],
             blurb='Every search type request (`_search`, `_msearch`, `_async_search`, `_count`, `_eql`, `_sql`, ES|QL `_query`...) that the Elasticsearch audit log saw, attributed through the '
             '`X-Opaque-Id` to the Kibana application or background task that issued it, and to the dashboard or visualization it was serving. Searches that Kibana runs against its own '
             'system indices (task manager, alerting framework, saved object reads) are excluded; what remains is load on your data.',
             answers=['Is Elasticsearch busy because of people in Kibana, because of Kibana background work (alerting rules, Fleet, telemetry) or because of other API clients?',
                      'Which indices and data streams receive the most searches, from how many users and applications?',
                      'Which dashboards and visualizations, by name, are behind the searches (the Sankey and the *Dashboards behind the searches* section)?',
                      'How far back do queries look, which search APIs are used, and who runs the widest and therefore most expensive time windows?',
                      'What does the slow log say: which indices are slow, is it getting worse, and whose searches are slow?',
                      'Which data tiers (hot, warm, cold, frozen) do searches hit, who reaches months-old data, and how slow is each tier?'],
             source='`stack_uam.search_requests` (Elasticsearch audit log, `authentication_success` events on the REST layer, with the request body when `emit_request_body` is on), '
                    '`stack_uam.slow_searches` (search slow log, one line per shard), the `kibana_resources` lookup for names and the `node_tiers` lookup (from Stack Monitoring node statistics) for data tiers.',
             tips='*Origin* separates people (`kibana`), automation (`kibana_task`) and direct API clients (`api`). The Sankey follows the time picker and the controls: band width is the number of searches; '
                  'click a block to isolate it, double click to reset. Slow log panels need slow logging enabled on the indices of interest.', h=15)
    y = headline(d, y, [
        dict(name='Search requests', color=E_BLUE, index=SEARCH, measure='COUNT(*)', fmt=FMT_NUMBER, unit='search type requests, all origins', desc='Search type REST requests (all origins, including service accounts).'),
        dict(name='From people in Kibana', color=E_TEAL, index=SEARCH, measure='COUNT(*)', cond='stack_uam.origination == "kibana"', fmt=FMT_NUMBER, unit='searches serving a person in Kibana',
             desc='Searches issued while serving a person in Kibana.'),
        dict(name='Kibana background', color=E_DARKBLUE, index=SEARCH, measure='COUNT(*)', cond='stack_uam.origination == "kibana_task"', fmt=FMT_NUMBER, unit='alerting rules, Fleet, telemetry...',
             desc='Searches run by Kibana tasks: alerting rules, Fleet, telemetry, agentless connectors...')],
        lambda g: d.pie('Searches by origin', g, SEARCH, 'STATS searches = COUNT(*) BY origin = stack_uam.origination | SORT searches DESC',
                        desc='kibana: a person in Kibana. kibana_task: Kibana background work. api: any other client.'))
    for (x, w), add in zip(tile_row(4), (
        lambda g: d.metric('Indices searched', g, SEARCH, 'MV_EXPAND stack_uam.search.index | STATS value = COUNT_DISTINCT(stack_uam.search.index)', icon='storage', subtitle='distinct index, alias and data stream names',
                           desc='Distinct index, alias and data stream names targeted by searches.'),
        lambda g: d.metric('Direct API', g, SEARCH, 'WHERE stack_uam.origination == "api" | STATS value = COUNT(*), secondary = COUNT_DISTINCT(user.name)', icon='console', fmt=FMT_NUMBER, color=PURPLE,
                           secondary_label='users', subtitle='searches not coming through Kibana', desc='Searches that did not come through Kibana (scripts, applications, curl).'),
        lambda g: d.metric('Median slow search', g, SLOW, 'STATS value = MEDIAN(stack_uam.search.duration)', fmt=FMT_DURATION_FINE, icon='clock', subtitle='half of the logged slow searches finish within',
                           desc='Median shard duration of searches in the slow log.'),
        lambda g: d.metric('p95 slow search', g, SLOW, 'STATS value = PERCENTILE(stack_uam.search.duration, 95)', fmt=FMT_DURATION_FINE, icon='clock', color=E_ORANGE, subtitle='95% of logged slow searches finish within',
                           desc='95th percentile shard duration in the slow log.'))):
        add(G(x, y, w, ROW_H))
    y += ROW_H
    y = d.section(y, 'Who generates search load', 'Which deployments and which Kibana applications or background tasks are behind the searches, and how does that flow into the indices?',
                  action='**Right-size.** If automation dominates, review alerting rule intervals and look-back windows before adding hardware.')
    d.pie('Searches by deployment', G(0, y, 14, 12), SEARCH, 'STATS searches = COUNT(*) BY deployment = stack_uam.deployment | SORT searches DESC | LIMIT 20',
          desc='Share of searches per monitored deployment or cluster.')
    d.xy('Searches over time by Kibana application', G(14, y, 34, 12), SEARCH, f'STATS searches = COUNT(*) BY s = stack_uam.application, t = {BUCKET}', series='area_stacked', curve=True,
         labels={'searches': 'Searches'}, desc='Searches per time bucket by Kibana application (dashboards, discover, lens...) or background task name.')
    y += 12
    d.sankey('Kibana application to index', G(0, y, 48, 16), 'logs-stack_uam.search_requests*', 'stack_uam.application', 'stack_uam.search.index', 'Kibana application / task', 'Index searched',
             desc='Flow of searches from the Kibana application or background task that issued them to the index patterns they hit. Band width is the number of searches; hover a band for the count, click a block to isolate it, double click to reset.')
    y += 16
    y = d.section(y, 'Dashboards behind the searches', 'Which dashboards and visualizations, by name, are the Elasticsearch searches serving?',
                  watch='Names come from the Kibana audit trail (kibana_resources lookup), joined on the saved object id carried by the X-Opaque-Id.',
                  action='**Fix the expensive dashboards first.** Many searches means many panels; a large window means a wide default time range.')
    d.table('Kibana resources by searches', G(0, y, 28, 14), SEARCH,
            f'WHERE kibana.saved_object.id IS NOT NULL | {LOOKUP} | WHERE stack_uam.resource.title IS NOT NULL | STATS searches = COUNT(*), users = COUNT_DISTINCT(user.name), indices = COUNT_DISTINCT(stack_uam.search.index), '
            'largest_window = MAX(stack_uam.search.date_range.duration), last_search = MAX(@timestamp) BY type = stack_uam.resource.type_label, resource = stack_uam.resource.title, space = kibana.space_id '
            '| SORT searches DESC | LIMIT 200 | KEEP type, resource, space, searches, users, indices, largest_window, last_search',
            labels={'type': 'Type', 'resource': 'Kibana resource', 'space': 'Space', 'searches': 'Searches', 'users': 'Users', 'indices': 'Indices', 'largest_window': 'Largest window', 'last_search': 'Last search'},
            formats={'largest_window': FMT_DURATION_MS}, sort=('searches', 'desc'), heat=('searches',), dense=True,
            desc='Searches attributed to a named dashboard, visualization, saved search or data view. Covers every search that carries the saved object id, even when the Kibana audit event of that request was not collected.')
    d.xy('Top resources by searches', G(28, y, 20, 14), SEARCH, f'WHERE kibana.saved_object.id IS NOT NULL | {LOOKUP} | WHERE stack_uam.resource.title IS NOT NULL | STATS searches = COUNT(*) BY x = stack_uam.resource.title | SORT searches DESC | LIMIT 12',
         series='bar_horizontal', labels={'searches': 'Searches'}, legend=False, value_labels=True, colors={'searches': E_PINK}, desc='The twelve named Kibana resources behind the most searches.')
    y += 14
    y = d.section(y, 'Indices', 'Which indices receive the most searches, from how many users and applications, and how far back do queries on them look?',
                  action='**Protect the busy indices** with the shard count and tier they need; indices nobody searches are retention candidates.')
    d.table('Indices', G(0, y, 48, 14), SEARCH,
            'MV_EXPAND stack_uam.search.index | STATS searches = COUNT(*), users = COUNT_DISTINCT(user.name), applications = COUNT_DISTINCT(stack_uam.application), from_people = COUNT(*) WHERE (stack_uam.origination == "kibana"), '
            'largest_window = MAX(stack_uam.search.date_range.duration), last_search = MAX(@timestamp) BY index = stack_uam.search.index '
            '| SORT searches DESC | LIMIT 50 | KEEP index, searches, from_people, users, applications, largest_window, last_search',
            labels={'index': 'Index', 'searches': 'Searches', 'from_people': 'From people', 'users': 'Users', 'applications': 'Applications', 'largest_window': 'Largest time window', 'last_search': 'Last search'},
            formats={'largest_window': FMT_DURATION_MS}, sort=('searches', 'desc'), heat=('searches', 'from_people'), desc='One row per index pattern as written in the request URL.')
    y += 14
    y = d.section(y, 'Users and applications', 'Who searches what? Users (people and service accounts) against the indices they touch.',
                  action='**Talk to the heavy searchers.** They are the first to notice a change and the first to benefit from tuning.')
    d.table('Users', G(0, y, 24, 14), SEARCH,
            'STATS searches = COUNT(*), indices = COUNT_DISTINCT(stack_uam.search.index), from_kibana = COUNT(*) WHERE (stack_uam.origination == "kibana"), background = COUNT(*) WHERE (stack_uam.origination == "kibana_task"), '
            'direct_api = COUNT(*) WHERE (stack_uam.origination == "api"), last_search = MAX(@timestamp) BY user = user.name '
            '| SORT searches DESC | LIMIT 200 | KEEP user, searches, indices, from_kibana, background, direct_api, last_search',
            labels={'user': 'User', 'searches': 'Searches', 'indices': 'Indices', 'from_kibana': 'Kibana (people)', 'background': 'Kibana background', 'direct_api': 'Direct API', 'last_search': 'Last search'},
            sort=('searches', 'desc'), heat=('searches',), desc='Searches per user, split by origin.')
    d.heatmap('Who searches which index', G(24, y, 24, 14), SEARCH,
              'MV_EXPAND stack_uam.search.index | STATS searches = COUNT(*) BY index = stack_uam.search.index, user = user.name | SORT searches DESC | LIMIT 300',
              desc='Searches per user (rows) and index (columns), top 300 combinations.')
    y += 14
    y = d.section(y, 'How queries look', 'How far back do queries reach, which search APIs are used, and who runs the widest time windows?',
                  action='**Narrow the windows.** 90d+ queries are the costly ones: check dashboard default time ranges and rule look-back periods.')
    d.pie('Time windows queried', G(0, y, 12, 12), SEARCH, 'WHERE stack_uam.search.date_range.window IS NOT NULL | STATS searches = COUNT(*) BY window = stack_uam.search.date_range.window | SORT window ASC',
          desc='Length of the time range in the query body (first range clause). 90d+ windows are the costly ones.')
    d.pie('Search endpoints', G(12, y, 12, 12), SEARCH, 'STATS searches = COUNT(*) BY endpoint = stack_uam.search.endpoint | SORT searches DESC | LIMIT 10', shape='waffle', desc='Search API used.')
    d.table('Widest time windows', G(24, y, 24, 12), SEARCH,
            'WHERE stack_uam.search.date_range.duration IS NOT NULL | STATS searches = COUNT(*), largest_window = MAX(stack_uam.search.date_range.duration), median_window = MEDIAN(stack_uam.search.date_range.duration), index = VALUES(stack_uam.search.index) '
            'BY user = user.name, application = stack_uam.application | SORT largest_window DESC | LIMIT 100 | KEEP user, application, index, searches, median_window, largest_window',
            labels={'user': 'User', 'application': 'Application', 'index': 'Indices', 'searches': 'Searches', 'median_window': 'Median window', 'largest_window': 'Largest window'},
            formats={'largest_window': FMT_DURATION_MS, 'median_window': FMT_DURATION_MS}, sort=('largest_window', 'desc'), heat=('largest_window',), heat_colors=RAMP_WARM,
            desc='Users and applications ranked by the widest time range they queried.')
    y += 12
    y = d.section(y, 'Slow searches', 'What does the slow log say: which indices are slow, is it getting worse, and whose searches are slow?',
                  watch='Requires slow logging on the indices of interest.', action='**Tune.** The slowest indices and the users behind them are the shortlist.')
    d.xy('Slow search duration over time', G(0, y, 24, 12), SLOW, f'STATS median = MEDIAN(stack_uam.search.duration), p95 = PERCENTILE(stack_uam.search.duration, 95), max = MAX(stack_uam.search.duration) BY t = {BUCKET}', series='line', curve=True,
         labels={'median': 'Median', 'p95': 'p95', 'max': 'Max'}, formats={'median': FMT_DURATION_FINE, 'p95': FMT_DURATION_FINE, 'max': FMT_DURATION_FINE}, colors={'median': E_TEAL, 'p95': E_YELLOW, 'max': E_PINK},
         desc='Shard level search durations from the slow log per time bucket.')
    d.table('Slowest indices', G(24, y, 24, 12), SLOW,
            'STATS p95 = PERCENTILE(stack_uam.search.duration, 95), max_duration = MAX(stack_uam.search.duration), slow_searches = COUNT(*), hits = SUM(stack_uam.search.hits) BY index = stack_uam.search.index '
            '| SORT p95 DESC | LIMIT 100 | KEEP index, p95, max_duration, slow_searches, hits',
            labels={'index': 'Index', 'p95': 'p95 duration', 'max_duration': 'Max duration', 'slow_searches': 'Slow searches', 'hits': 'Hits'},
            formats={'p95': FMT_DURATION_FINE, 'max_duration': FMT_DURATION_FINE, 'hits': FMT_NUMBER}, sort=('p95', 'desc'), heat=('p95',), heat_colors=RAMP_WARM, desc='Indices ranked by p95 slow search duration.')
    y += 12
    d.table('Slow searches by user and application', G(0, y, 48, 12), SLOW,
            'STATS slow_searches = COUNT(*), median_duration = MEDIAN(stack_uam.search.duration), p95 = PERCENTILE(stack_uam.search.duration, 95), max_duration = MAX(stack_uam.search.duration), indices = VALUES(stack_uam.search.index) '
            'BY user = user.name, application = stack_uam.application | SORT slow_searches DESC | LIMIT 200 | KEEP user, application, indices, slow_searches, median_duration, p95, max_duration',
            labels={'user': 'User', 'application': 'Application', 'indices': 'Indices', 'slow_searches': 'Slow searches', 'median_duration': 'Median', 'p95': 'p95', 'max_duration': 'Max'},
            formats={'median_duration': FMT_DURATION_FINE, 'p95': FMT_DURATION_FINE, 'max_duration': FMT_DURATION_FINE}, sort=('slow_searches', 'desc'), heat=('slow_searches', 'p95'), heat_colors=RAMP_WARM,
            desc='Whose searches end up in the slow log, through which Kibana application, and how slow they are.')
    y += 12
    y = d.section(y, 'Storage tiers', 'Which data tiers do searches hit, who reaches back into months-old data, and how slow is each tier?',
                  watch='Tier per shard comes from the slow log: searchable snapshot index names (cold, frozen) or the roles of the node that ran the shard (node_tiers lookup, needs Stack Monitoring). "Reaches back" is the age of the oldest data a query asks for.',
                  action='**Align retention with use.** If nobody reaches cold data, shorten the hot phase; if many do, move that data up a tier.')
    d.pie('Shard hits by tier', G(0, y, 10, 12), SLOW, f'{TIER} | STATS shard_hits = COUNT(*) BY tier | SORT tier ASC', labels={'shard_hits': 'Shard hits'},
          desc='Slow log lines (one per shard phase) by the data tier of the shard. "unknown": no node_tiers entry for the node, usually because Stack Monitoring is not collected.')
    d.xy('Slow search duration by tier', G(10, y, 14, 12), SLOW, f'{TIER} | STATS median = MEDIAN(stack_uam.search.duration), p95 = PERCENTILE(stack_uam.search.duration, 95) BY x = tier | SORT x ASC',
         series='bar', labels={'median': 'Median', 'p95': 'p95'}, formats={'median': FMT_DURATION_FINE, 'p95': FMT_DURATION_FINE}, colors={'median': E_TEAL, 'p95': E_PINK}, legend_pos='bottom', value_labels=True,
         desc='Median and 95th percentile shard duration per tier. Cold and frozen shards are expected to be slower; the question is by how much and how often they are hit.')
    d.xy('Shard hits over time by tier', G(24, y, 24, 12), SLOW, f'{TIER} | STATS shard_hits = COUNT(*) BY s = tier, t = {BUCKET}', series='area_stacked', curve=True, labels={'shard_hits': 'Shard hits'},
         desc='Slow log lines per time bucket, stacked by tier. A growing cold or frozen share means queries are reaching further back, or data is ageing out of the hot tier faster than people stop needing it.')
    y += 12
    d.pie('How far back searches reach', G(0, y, 12, 12), SEARCH, 'WHERE stack_uam.search.date_range.reach IS NOT NULL | STATS searches = COUNT(*) BY reach = stack_uam.search.date_range.reach | SORT reach ASC', shape='waffle',
          desc='Age of the oldest data each search asks for (time of the search minus the lower bound of its range clause). Data older than the hot phase of your ILM policies is served by warm, cold or frozen shards.')
    d.table('Who reaches old data', G(12, y, 36, 12), SEARCH,
            'WHERE stack_uam.search.date_range.oldest_age_days >= 30 | STATS searches = COUNT(*), oldest_days = MAX(stack_uam.search.date_range.oldest_age_days), median_days = MEDIAN(stack_uam.search.date_range.oldest_age_days), '
            'indices = VALUES(stack_uam.search.index), last_search = MAX(@timestamp) BY user = user.name, application = stack_uam.application, origin = stack_uam.origination '
            '| SORT searches DESC | LIMIT 200 | KEEP user, application, origin, indices, searches, median_days, oldest_days, last_search',
            labels={'user': 'User', 'application': 'Application', 'origin': 'Origin', 'indices': 'Indices', 'searches': 'Searches', 'median_days': 'Median age (days)', 'oldest_days': 'Oldest age (days)', 'last_search': 'Last search'},
            sort=('searches', 'desc'), heat=('searches', 'oldest_days'), heat_colors=RAMP_WARM, dense=True,
            desc='Searches asking for data at least 30 days old, by user and application. These are the queries that keep the warm, cold and frozen tiers busy; check whether a dashboard default time range or an alerting rule is behind them.')
    y += 12
    d.table('Cold, frozen and warm shard hits by user and Kibana resource', G(0, y, 30, 12), SLOW,
            f'{TIER} | WHERE tier IN ("warm", "cold", "frozen") | {LOOKUP} | STATS shard_hits = COUNT(*), p95 = PERCENTILE(stack_uam.search.duration, 95), indices = COUNT_DISTINCT(stack_uam.search.index), last_hit = MAX(@timestamp) '
            'BY tier, user = user.name, application = stack_uam.application, resource = stack_uam.resource.title | SORT shard_hits DESC | LIMIT 200 | KEEP tier, user, application, resource, shard_hits, indices, p95, last_hit',
            labels={'tier': 'Tier', 'user': 'User', 'application': 'Application', 'resource': 'Kibana resource', 'shard_hits': 'Shard hits', 'indices': 'Indices', 'p95': 'p95 duration', 'last_hit': 'Last hit'},
            formats={'p95': FMT_DURATION_FINE}, sort=('shard_hits', 'desc'), heat=('shard_hits',), heat_colors=RAMP_WARM, dense=True,
            desc='Who hits shards outside the hot tier, through which Kibana application and which dashboard or visualization (by name). Empty when every shard hit is in the hot tier.')
    d.table('Nodes', G(30, y, 18, 12), SLOW,
            f'{TIER} | STATS shard_hits = COUNT(*), p95 = PERCENTILE(stack_uam.search.duration, 95), indices = COUNT_DISTINCT(stack_uam.search.index) BY node = elasticsearch.node.name, tier | SORT shard_hits DESC | LIMIT 100 | KEEP node, tier, shard_hits, indices, p95',
            labels={'node': 'Node', 'tier': 'Tier', 'shard_hits': 'Shard hits', 'indices': 'Indices', 'p95': 'p95 duration'}, formats={'p95': FMT_DURATION_FINE}, sort=('shard_hits', 'desc'), heat=('shard_hits',), dense=True,
            desc='Slow log lines per node with the tier of the node. Uneven shard hits across nodes of the same tier point at hot shards or an unbalanced allocation.')
    return d


# ============================================================================== 5. Query Analysis
def build_queries(nav):
    an = 'WHERE stack_uam.search.field_count > 0 OR stack_uam.search.has_aggregations == true'
    d = Dash('queries', '[Stack UAM] Query Analysis',
             'What search requests actually do: the fields they filter, aggregate, sort and return, the query and aggregation types, the sizes, and the recurring query shapes. Extracted from request bodies in the Elasticsearch audit log.',
             [DS[SEARCH]], controls=[('stack_uam.deployment', 'Deployment'), ('stack_uam.origination', 'Origin', ('kibana', 'api')), ('stack_uam.search.index', 'Index'), ('user.name', 'User'), ('stack_uam.application', 'Kibana application'), ('stack_uam.search.language', 'Language'), ('stack_uam.search.fields.all', 'Field')])
    y = hero(d, nav, 'Query Analysis',
             intro='**What do the queries actually ask for?** Request bodies parsed into the fields they touch, the clause types they use, the sizes they request and the shapes that keep recurring. People only by default; switch *Origin* to `kibana_task` for rules and background jobs.',
             pillars=[('Fields', 'Filtered, aggregated, sorted or returned'), ('Types', 'Query clauses and aggregations'),
                      ('Shapes', 'The same query, many times over'), ('Impact', 'Who depends on which field before you change it')],
             blurb='What search requests actually do. The request body of every audited search is parsed into the fields it filters, aggregates, sorts and returns, the query and aggregation types it uses, '
             'the requested `size`, and a *query shape*: a fingerprint of the structure of the query with the values removed, so that the same dashboard panel always produces the same shape.',
             answers=['Which fields are queried most, in which role (filter, aggregation, sort, returned), and which mapped fields does nobody use?',
                      'Which query and aggregation types dominate an index, and are there expensive patterns (wildcards, scripts, large `size`, many aggregations)?',
                      'Which query shapes recur, how often, and which dashboard or visualization (by name) produces them?',
                      'Which fields does each user and application depend on, so that a mapping or data model change can be assessed before it is made?'],
             source='`stack_uam.search_requests` with the `stack_uam.search.*` analysis fields (`fields.query`, `fields.aggregation`, `fields.sort`, `fields.returned`, `query_types`, `aggregation_types`, `shape`, `shape_id`, `size`). '
                    'Requires `xpack.security.audit.logfile.events.emit_request_body: true` on the monitored cluster.',
             tips='The *Origin* control starts on people (`kibana`, `api`): one alerting rule firing every minute would otherwise bury every human query. Add `kibana_task` to analyse what rules and Kibana housekeeping ask for. '
                  'Use the *Index* control next: field usage only makes sense per index. The *Field* control filters to requests that touch a given field anywhere. '
                  'Bodies are analysed in full and stored truncated to 2 KB; `query_truncated` marks the requests where that happened.')
    y = headline(d, y, [
        dict(name='Analysed requests', color=E_BLUE, index=SEARCH, measure='COUNT(*)', cond=an[6:], fmt=FMT_NUMBER, unit='requests with a parsable body', desc='Requests whose body could be analysed.'),
        dict(name='Distinct fields', color=E_TEAL, index=SEARCH, measure='COUNT_DISTINCT(stack_uam.search.fields.all)', cond=an[6:], unit='field names referenced by requests',
             desc='Distinct field names referenced by queries, aggregations, sorts and returned fields.'),
        dict(name='Query shapes', color=E_YELLOW, index=SEARCH, measure='COUNT_DISTINCT(stack_uam.search.shape_id)', cond=an[6:], unit='distinct query structures', desc='Distinct query shapes (the structure of a query with the values removed).')],
        lambda g: d.pie('Query clause types', g, SEARCH, f'{an} | MV_EXPAND stack_uam.search.query_types | STATS requests = COUNT(*) BY stack_uam.search.query_types | SORT requests DESC | LIMIT 30', shape='treemap',
                        desc='Query DSL clause types across analysed requests. Wildcard, regexp and script clauses are the expensive ones.'))
    for (x, w), add in zip(tile_row(5), (
        lambda g: d.metric('Fields per request', g, SEARCH, f'{an} | STATS value = AVG(stack_uam.search.field_count), secondary = MAX(stack_uam.search.field_count)', fmt=FMT_DEC1, icon='aggregate',
                           secondary_label='max', subtitle='distinct fields a request touches, on average', desc='Average and maximum number of distinct fields referenced by a request.'),
        lambda g: d.gauge('With aggregations', g, SEARCH, f'{an} | STATS a = COUNT(*) WHERE (stack_uam.search.has_aggregations == true), total = COUNT(*) | EVAL value = CASE(total > 0, TO_DOUBLE(a) / total, 0.0), max = 1.0 | KEEP value, max',
                          color=E_BLUE, label='Requests with aggregations', subtitle='share of analysed requests', desc='Share of analysed requests containing at least one aggregation.'),
        lambda g: d.metric('Average size', g, SEARCH, f'{an} | WHERE stack_uam.search.size IS NOT NULL | STATS value = AVG(stack_uam.search.size), secondary = MAX(stack_uam.search.size)', fmt=FMT_DEC1, icon='sortable',
                           secondary_label='max', subtitle='hits requested per search (size)', desc='Average and maximum number of hits requested (size parameter).'),
        lambda g: d.metric('ES|QL queries', g, SEARCH, 'WHERE stack_uam.search.language == "esql" | STATS value = COUNT(*)', icon='console', color=PURPLE, fmt=FMT_NUMBER, subtitle='requests to the _query endpoint',
                           desc='Requests to the ES|QL _query endpoint.'),
        lambda g: d.metric('Scripted queries', g, SEARCH, 'WHERE stack_uam.search.query_types == "script" OR stack_uam.search.query_types == "script_score" | STATS value = COUNT(*)', icon='editorCodeBlock', color=YELLOW, fmt=FMT_NUMBER,
                           subtitle='script or script_score clauses, the most expensive kind', desc='Requests using script or script_score queries, which are usually the most expensive clause types.'))):
        add(G(x, y, w, ROW_H))
    y += ROW_H
    y = d.section(y, 'Fields', 'Which fields do queries filter on, aggregate on and sort by?',
                  action='**Review the mapping.** Filtered fields need to be indexed, aggregated and sorted fields need doc values; a field absent here may need neither.')
    d.tagcloud('Fields filtered on', G(0, y, 16, 14), SEARCH, f'{an} | MV_EXPAND stack_uam.search.fields.query | STATS requests = COUNT(*) BY stack_uam.search.fields.query | SORT requests DESC | LIMIT 60',
               desc='Fields used in query clauses (term, match, range, exists, wildcard, multi_match fields...), sized by number of requests.')
    d.xy('Fields aggregated on', G(16, y, 16, 14), SEARCH, f'{an} | MV_EXPAND stack_uam.search.fields.aggregation | STATS requests = COUNT(*) BY x = stack_uam.search.fields.aggregation | SORT requests DESC | LIMIT 12', series='bar_horizontal',
         labels={'requests': 'Requests'}, legend=False, value_labels=True, colors={'requests': TEAL}, desc='Fields used by aggregations (terms, date_histogram, cardinality, sum...).')
    d.xy('Fields sorted by', G(32, y, 16, 14), SEARCH, f'{an} | MV_EXPAND stack_uam.search.fields.sort | STATS requests = COUNT(*) BY x = stack_uam.search.fields.sort | SORT requests DESC | LIMIT 12', series='bar_horizontal',
         labels={'requests': 'Requests'}, legend=False, value_labels=True, colors={'requests': PURPLE}, desc='Fields in sort clauses.')
    y += 14
    y = d.section(y, 'Queries by dashboard', 'Which dashboards and visualizations run which query shapes, on which indices?',
                  watch='The saved object id in the X-Opaque-Id is joined to its name from the Kibana audit trail.',
                  action='**Simplify.** A dashboard with many shapes has many panels; a shape with many fields is a candidate for a simpler visualization.')
    d.table('Query shapes by Kibana resource', G(0, y, 32, 14), SEARCH,
            f'{an} AND kibana.saved_object.id IS NOT NULL | {LOOKUP} | WHERE stack_uam.resource.title IS NOT NULL | STATS requests = COUNT(*), users = COUNT_DISTINCT(user.name), indices = VALUES(stack_uam.search.index), shape = MAX(stack_uam.search.shape), fields = MAX(stack_uam.search.field_count) '
            'BY resource = stack_uam.resource.title, type = stack_uam.resource.type_label, stack_uam.search.shape_id | SORT requests DESC | LIMIT 300 | KEEP type, resource, shape, indices, fields, requests, users',
            labels={'type': 'Type', 'resource': 'Kibana resource', 'shape': 'Query shape', 'indices': 'Indices', 'fields': 'Fields', 'requests': 'Requests', 'users': 'Users'}, sort=('requests', 'desc'), heat=('requests',), dense=True,
            desc='One row per Kibana resource and query shape: what each dashboard or visualization actually asks Elasticsearch. A dashboard with many shapes has many different panels; a shape with many fields is a candidate for simplification.')
    d.table('Fields used by each Kibana resource', G(32, y, 16, 14), SEARCH,
            f'{an} AND kibana.saved_object.id IS NOT NULL | {LOOKUP} | WHERE stack_uam.resource.title IS NOT NULL | MV_EXPAND stack_uam.search.fields.all | STATS requests = COUNT(*) BY resource = stack_uam.resource.title, field = stack_uam.search.fields.all '
            '| SORT requests DESC | LIMIT 300 | KEEP resource, field, requests',
            labels={'resource': 'Kibana resource', 'field': 'Field', 'requests': 'Requests'}, sort=('requests', 'desc'), heat=('requests',), dense=True, desc='Fields referenced by the queries of each named Kibana resource.')
    y += 14
    y = d.section(y, 'Fields by index', 'For each index, which fields are queried and how?', watch='Use the Index control to review one index at a time.',
                  action='**Plan mapping changes.** Fields nobody queries can be disabled or dropped; fields only ever filtered do not need doc values.')
    d.table('Fields per index', G(0, y, 48, 14), SEARCH,
            f'{an} | MV_EXPAND stack_uam.search.index | MV_EXPAND stack_uam.search.fields.all | STATS requests = COUNT(*), users = COUNT_DISTINCT(user.name), '
            'filtered = COUNT(*) WHERE (stack_uam.search.fields.all IN (stack_uam.search.fields.query)), aggregated = COUNT(*) WHERE (stack_uam.search.fields.all IN (stack_uam.search.fields.aggregation)), '
            'sorted = COUNT(*) WHERE (stack_uam.search.fields.all IN (stack_uam.search.fields.sort)), last_used = MAX(@timestamp) BY index = stack_uam.search.index, field = stack_uam.search.fields.all '
            '| SORT requests DESC | LIMIT 300 | KEEP index, field, requests, filtered, aggregated, sorted, users, last_used',
            labels={'index': 'Index', 'field': 'Field', 'requests': 'Requests', 'filtered': 'Filtered', 'aggregated': 'Aggregated', 'sorted': 'Sorted', 'users': 'Users', 'last_used': 'Last used'},
            sort=('requests', 'desc'), heat=('requests', 'filtered', 'aggregated'), dense=True, desc='Field usage per index, broken down by how the field is used.')
    d.heatmap('Fields by index', G(0, y + 14, 48, 12), SEARCH,
              f'{an} | MV_EXPAND stack_uam.search.index | MV_EXPAND stack_uam.search.fields.all | STATS requests = COUNT(*) BY field = stack_uam.search.fields.all, index = stack_uam.search.index | SORT requests DESC | LIMIT 100',
              desc='Requests per index (rows) and field (columns), top 100 combinations.')
    y += 26
    y = d.section(y, 'Query and aggregation types', 'What kinds of aggregations and query languages do requests use?',
                  action='**Hunt the expensive patterns.** High cardinality terms aggregations, wildcard, regexp and script clauses are the usual performance suspects.')
    d.pie('Aggregation types', G(0, y, 24, 14), SEARCH, f'{an} | MV_EXPAND stack_uam.search.aggregation_types | STATS requests = COUNT(*) BY stack_uam.search.aggregation_types | SORT requests DESC | LIMIT 30', shape='treemap',
          desc='Aggregation types across analysed requests.')
    d.xy('Requests over time by language', G(24, y, 24, 14), SEARCH, f'STATS requests = COUNT(*) BY s = stack_uam.search.language, t = {BUCKET}', series='bar_stacked',
         labels={'requests': 'Requests'}, desc='Query DSL versus ES|QL, SQL and EQL over time.')
    y += 14
    y = d.section(y, 'Query shapes', 'The same query with different values is one shape. Which shapes recur, and who runs them?',
                  action='**Target the repeaters.** A shape run thousands of times by one background task is the best return on tuning.')
    d.table('Top query shapes', G(0, y, 48, 14), SEARCH,
            f'{an} | STATS requests = COUNT(*), users = COUNT_DISTINCT(user.name), applications = VALUES(stack_uam.application), indices = VALUES(stack_uam.search.index), shape = MAX(stack_uam.search.shape), last_seen = MAX(@timestamp) BY stack_uam.search.shape_id '
            '| SORT requests DESC | LIMIT 200 | KEEP shape, requests, users, applications, indices, last_seen',
            labels={'shape': 'Query shape', 'requests': 'Requests', 'users': 'Users', 'applications': 'Applications', 'indices': 'Indices', 'last_seen': 'Last seen'}, sort=('requests', 'desc'), heat=('requests',), dense=True,
            desc='Query shape: language, clause types, filtered fields, aggregation types and fields, size. Values (terms, dates) are removed so identical patterns group together.')
    y += 14
    y = d.section(y, 'Sizes and ES|QL', 'How many hits do requests ask for, and which ES|QL functions are used?',
                  action='**Reduce payloads.** Requests asking for thousands of hits rarely need them.')
    d.xy('Requested size', G(0, y, 24, 12), SEARCH,
         f'{an} | WHERE stack_uam.search.size IS NOT NULL | EVAL x = CASE(stack_uam.search.size == 0, "0 (aggregations only)", stack_uam.search.size <= 10, "1-10", stack_uam.search.size <= 100, "11-100", stack_uam.search.size <= 1000, "101-1,000", stack_uam.search.size <= 10000, "1,001-10,000", "10,000+") '
         '| STATS requests = COUNT(*) BY x | SORT x ASC', series='bar', labels={'requests': 'Requests'}, legend=False, value_labels=True, colors={'requests': BLUE},
         desc='Distribution of the size parameter. size 0 means the request only wants aggregations; very large sizes pull many documents.')
    d.tagcloud('ES|QL functions', G(24, y, 24, 12), SEARCH, 'WHERE stack_uam.search.language == "esql" | MV_EXPAND stack_uam.search.functions | STATS requests = COUNT(*) BY stack_uam.search.functions | SORT requests DESC | LIMIT 40',
               desc='Functions used in ES|QL queries, sized by number of requests.')
    y += 12
    y = d.section(y, 'Fields by user and application', 'Who relies on which fields, and which Kibana application or background task drives the usage of each field?',
                  action='**Assess impact** before changing a field: this is who and what depends on it.')
    d.table('Who uses which fields', G(0, y, 24, 12), SEARCH,
            f'{an} | MV_EXPAND stack_uam.search.fields.all | STATS requests = COUNT(*), indices = COUNT_DISTINCT(stack_uam.search.index) BY user = user.name, field = stack_uam.search.fields.all | SORT requests DESC | LIMIT 300 | KEEP user, field, requests, indices',
            labels={'user': 'User', 'field': 'Field', 'requests': 'Requests', 'indices': 'Indices'}, sort=('requests', 'desc'), heat=('requests',), dense=True, desc='Field usage per user.')
    d.table('Applications and the fields they query', G(24, y, 24, 12), SEARCH,
            f'{an} | MV_EXPAND stack_uam.search.fields.all | STATS requests = COUNT(*), users = COUNT_DISTINCT(user.name) BY application = stack_uam.application, field = stack_uam.search.fields.all | SORT requests DESC | LIMIT 300 | KEEP application, field, requests, users',
            labels={'application': 'Application', 'field': 'Field', 'requests': 'Requests', 'users': 'Users'}, sort=('requests', 'desc'), heat=('requests',), dense=True,
            desc='Field usage per Kibana application or background task.')
    return d


# ============================================================================== 6. Kibana Requests to Elasticsearch
def build_requests(nav):
    d = Dash('requests', '[Stack UAM] Kibana Requests to Elasticsearch',
             'Kibana requests mapped to the Elasticsearch searches they triggered. Kibana audit events and Elasticsearch audit events of one request share the request id (trace.id / X-Opaque-Id).',
             [DS[REQ]], controls=[('stack_uam.deployment', 'Deployment'), ('user.name', 'User'), ('stack_uam.request.primary_resource.title', 'Kibana resource'), ('stack_uam.request.application', 'Application'), ('stack_uam.request.indices', 'Index')])
    y = hero(d, nav, 'Kibana Requests to Elasticsearch',
             intro='**One click in Kibana, how many searches in Elasticsearch?** Both audit trails joined on the request id, so every dashboard view can be priced in searches.',
             pillars=[('Requests', 'Who made them and which dashboard they were about'), ('Fan-out', 'Searches per Kibana request'),
                      ('Indices', 'What each dashboard hits'), ('Windows', 'How far back requests reach')],
             blurb='The join of both audit trails: one row per Kibana request, with the person who made it, the dashboard or visualization it was about (by name), and every Elasticsearch search it caused, '
             'on which indices and over which time windows. The link is the Kibana request id (`trace.id`), which Kibana forwards to Elasticsearch as the first part of the `X-Opaque-Id` header.',
             answers=['Which dashboards cost the most, measured in Elasticsearch searches per request and in the widest time windows they ask for?',
                      'Which users drive the search load, and through which Kibana resources?',
                      'How many Elasticsearch searches does a typical Kibana request fan out into, and how is that changing over time?',
                      'Which requests were denied, and what did they try to reach?'],
             source='`stack_uam.requests`, a pivot transform that groups `stack_uam.kibana_activity` and `stack_uam.search_requests` by `stack_uam.request_id` and keeps the Kibana side (user, resource) next to the Elasticsearch side (searches, indices, windows).',
             tips='The *Correlated share* tile tells you how many Kibana requests found their Elasticsearch searches; it is low when Kibana or Elasticsearch audit logs are missing for part of the period. '
                  'Requests from scripts and other API clients never appear here, only in Search Activity. The Sankey is weighted by the number of Elasticsearch searches, not by Kibana requests.')
    y = headline(d, y, [
        dict(name='Kibana requests', color=E_PINK, index=REQ, measure='COUNT(*)', fmt=FMT_NUMBER, unit='distinct Kibana request ids', desc='Distinct Kibana request ids.'),
        dict(name='Elasticsearch searches', color=E_TEAL, index=REQ, measure='SUM(stack_uam.request.es_search_count)', fmt=FMT_NUMBER, unit='searches those requests triggered', desc='Searches triggered by Kibana requests.'),
        dict(name='Users', color=E_YELLOW, index=REQ, measure='COUNT_DISTINCT(user.name)', unit='people behind the requests', desc='Distinct users behind the Kibana requests.')],
        lambda g: d.pie('Searches by resource', g, REQ,
                        'WHERE stack_uam.request.primary_resource.title IS NOT NULL | STATS searches = SUM(stack_uam.request.es_search_count) BY stack_uam.request.primary_resource.type_label, stack_uam.request.primary_resource.title | SORT searches DESC | LIMIT 60',
                        shape='treemap', desc='Elasticsearch searches by resource type and resource name. The biggest boxes are the most expensive dashboards.'))
    for (x, w), add in zip(tile_row(5), (
        lambda g: d.gauge('Correlated with searches', g, REQ, 'STATS c = COUNT(*) WHERE (stack_uam.request.es_search_count > 0 AND stack_uam.request.kibana_event_count > 0), total = COUNT(*) | EVAL value = CASE(total > 0, TO_DOUBLE(c) / total, 0.0), max = 1.0 | KEEP value, max',
                          color=E_BLUE, label='Correlated share', subtitle='requests with both a Kibana and an Elasticsearch side', desc='Share of requests that have both a Kibana audit side and Elasticsearch searches. Low when one of the audit logs is missing for part of the period.'),
        lambda g: d.metric('Searches per request', g, REQ, 'WHERE stack_uam.request.es_search_count > 0 | STATS value = AVG(stack_uam.request.es_search_count), secondary = MAX(stack_uam.request.es_search_count)', fmt=FMT_DEC1, icon='aggregate',
                           secondary_label='max', subtitle='Elasticsearch searches one Kibana request fans out into', desc='Average and maximum number of Elasticsearch searches a single Kibana request triggers (a dashboard with many panels triggers many).'),
        lambda g: d.metric('Median request duration', g, REQ, 'WHERE stack_uam.request.duration_ms IS NOT NULL | STATS value = MEDIAN(stack_uam.request.duration_ms)', fmt=FMT_DURATION_MS, icon='clock', subtitle='first to last correlated event',
                           desc='Time between the first and the last correlated event of a request.'),
        lambda g: d.metric('Largest time window', g, REQ, 'STATS value = MAX(stack_uam.request.max_time_window_ms)', fmt=FMT_DURATION_MS, icon='calendar', color=YELLOW, subtitle='widest time range any request asked for',
                           desc='Widest query time range asked for by a Kibana request.'),
        lambda g: d.metric('Denied actions', g, REQ, 'STATS value = SUM(stack_uam.request.denied_count)', icon='lock', palette=DENIED_PAL, subtitle='refused for lack of privilege', desc='Denied Kibana actions inside these requests. Pink when above zero.'))):
        add(G(x, y, w, ROW_H))
    y += ROW_H
    y = d.section(y, 'Where does the Elasticsearch load come from', 'Which Kibana resources (dashboards first, then visualizations, then data views) generate the searches over time?',
                  action='**Start with the biggest contributors.** Those are the dashboards worth optimising.')
    d.xy('Elasticsearch searches over time by Kibana resource', G(0, y, 48, 12), REQ,
         f'WHERE stack_uam.request.primary_resource.title IS NOT NULL | STATS searches = SUM(stack_uam.request.es_search_count) BY s = stack_uam.request.primary_resource.title, t = {BUCKET}', series='area_stacked', curve=True,
         labels={'searches': 'Searches'}, desc='Searches per time bucket, split by the Kibana resource behind the request.')
    y += 12
    y = d.section(y, 'Resources', 'Rank dashboards and visualizations by the Elasticsearch work they cause.',
                  action='**Fewer panels, narrower windows.** Many searches per request means too many panels; a huge largest window means a dashboard scanning history by default.')
    d.table('Kibana resources by Elasticsearch load', G(0, y, 28, 14), REQ,
            'WHERE stack_uam.request.primary_resource.title IS NOT NULL | STATS searches = SUM(stack_uam.request.es_search_count), requests = COUNT(*), users = COUNT_DISTINCT(user.name), '
            'per_request = AVG(stack_uam.request.es_search_count), largest_window = MAX(stack_uam.request.max_time_window_ms), indices = COUNT_DISTINCT(stack_uam.request.indices) '
            'BY type = stack_uam.request.primary_resource.type_label, resource = stack_uam.request.primary_resource.title | SORT searches DESC | LIMIT 200 | KEEP type, resource, searches, requests, per_request, users, indices, largest_window',
            labels={'type': 'Type', 'resource': 'Resource', 'searches': 'Searches', 'requests': 'Requests', 'per_request': 'Searches / request', 'users': 'Users', 'indices': 'Indices', 'largest_window': 'Largest window'},
            formats={'largest_window': FMT_DURATION_MS, 'per_request': FMT_DEC1}, sort=('searches', 'desc'), heat=('searches', 'per_request'), desc='Resources ranked by the number of Elasticsearch searches they caused.')
    d.xy('Top resources', G(28, y, 20, 14), REQ, 'WHERE stack_uam.request.primary_resource.title IS NOT NULL | STATS searches = SUM(stack_uam.request.es_search_count) BY x = stack_uam.request.primary_resource.title | SORT searches DESC | LIMIT 12',
         series='bar_horizontal', labels={'searches': 'Searches'}, legend=False, value_labels=True, colors={'searches': PINK}, desc='The twelve resources that caused the most searches.')
    y += 14
    y = d.section(y, 'Indices', 'Which indices does each dashboard hit, and who searches which index through Kibana?',
                  action='**Follow the flow.** A dashboard hitting many unrelated indices may need a dedicated data view.')
    d.sankey('Kibana resource to index', G(0, y, 48, 16), 'logs-stack_uam.requests*', 'stack_uam.request.primary_resource.title', 'stack_uam.request.indices', 'Kibana resource', 'Index searched',
             sum_field='stack_uam.request.es_search_count', desc='Flow of Elasticsearch searches from the Kibana dashboard or visualization (by name) to the indices it searched. Band width is the number of searches. Hover for counts, click a block to isolate it, double click to reset.')
    y += 16
    d.table('Indices searched per Kibana resource', G(0, y, 24, 14), REQ,
            'WHERE stack_uam.request.indices IS NOT NULL | MV_EXPAND stack_uam.request.indices | STATS requests = COUNT(*), searches = SUM(stack_uam.request.es_search_count), users = COUNT_DISTINCT(user.name) '
            'BY resource = stack_uam.request.primary_resource.title, index = stack_uam.request.indices | SORT searches DESC | LIMIT 300 | KEEP resource, index, requests, searches, users',
            labels={'resource': 'Kibana resource', 'index': 'Index', 'requests': 'Requests', 'searches': 'Searches', 'users': 'Users'}, sort=('searches', 'desc'), heat=('searches',), dense=True,
            desc='Index patterns searched on behalf of each Kibana resource.')
    d.heatmap('Who searches which index through Kibana', G(24, y, 24, 14), REQ,
              'WHERE stack_uam.request.indices IS NOT NULL | MV_EXPAND stack_uam.request.indices | STATS requests = COUNT(*) BY index = stack_uam.request.indices, user = user.name | SORT requests DESC | LIMIT 300',
              desc='Kibana requests per user (rows) and index (columns).')
    y += 14
    y = d.section(y, 'Users', 'Which users drive the most Elasticsearch work from Kibana, and through which applications?',
                  action='**Balance the load.** A few users driving most searches may be better served by scheduled reports than live dashboards.')
    d.table('Users by Elasticsearch load', G(0, y, 24, 12), REQ,
            'STATS searches = SUM(stack_uam.request.es_search_count), requests = COUNT(*), resources = COUNT_DISTINCT(stack_uam.request.primary_resource.id), indices = COUNT_DISTINCT(stack_uam.request.indices), largest_window = MAX(stack_uam.request.max_time_window_ms) BY user = user.name '
            '| SORT searches DESC | LIMIT 200 | KEEP user, searches, requests, resources, indices, largest_window',
            labels={'user': 'User', 'searches': 'Searches', 'requests': 'Requests', 'resources': 'Kibana resources', 'indices': 'Indices', 'largest_window': 'Largest window'}, formats={'largest_window': FMT_DURATION_MS},
            sort=('searches', 'desc'), heat=('searches',), desc='Users ranked by the Elasticsearch searches their Kibana requests caused.')
    d.pie('Searches by user and application', G(24, y, 24, 12), REQ, 'STATS searches = SUM(stack_uam.request.es_search_count) BY user.name, stack_uam.request.application | SORT searches DESC | LIMIT 40', shape='mosaic',
          desc='Users (rows) by Kibana application (columns), sized by searches.')
    y += 12
    y = d.section(y, 'Recent requests', 'The raw list: the latest Kibana requests with their resource, actions, searches and indices.',
                  action='**Trace one request.** Copy its request id to find both sides of it in Discover.')
    d.table('Recent requests', G(0, y, 48, 16), REQ,
            'SORT @timestamp DESC | LIMIT 500 | KEEP @timestamp, user.name, stack_uam.request.application, stack_uam.request.primary_resource.type_label, stack_uam.request.primary_resource.title, '
            'stack_uam.request.actions, stack_uam.request.es_search_count, stack_uam.request.indices, stack_uam.request.max_time_window_ms, stack_uam.request.duration_ms, stack_uam.request.denied_count, stack_uam.request_id',
            labels={'@timestamp': 'Time', 'user.name': 'User', 'stack_uam.request.application': 'Application', 'stack_uam.request.primary_resource.type_label': 'Type',
                    'stack_uam.request.primary_resource.title': 'Kibana resource', 'stack_uam.request.actions': 'Actions', 'stack_uam.request.es_search_count': 'Searches',
                    'stack_uam.request.indices': 'Indices', 'stack_uam.request.max_time_window_ms': 'Largest window', 'stack_uam.request.duration_ms': 'Duration', 'stack_uam.request.denied_count': 'Denied', 'stack_uam.request_id': 'Request id'},
            formats={'stack_uam.request.max_time_window_ms': FMT_DURATION_MS, 'stack_uam.request.duration_ms': FMT_DURATION_MS}, sort=('@timestamp', 'desc'), dense=True,
            desc='Latest 500 Kibana requests.')
    return d


def main():
    keys = [('executive', 'Executive Summary'), ('overview', 'Kibana Activity Overview'), ('saved_objects', 'Saved Objects'), ('authentication', 'Authentication and Sessions'),
            ('search', 'Elasticsearch Search Activity'), ('queries', 'Query Analysis'), ('requests', 'Kibana Requests to Elasticsearch')]
    ids = {k: f'{PKG}-{uid(k)}' for k, _ in keys}
    nav = keys
    # Build (and validate every query) first, write last: a failure half-way must not leave the package without dashboards.
    objs = []
    for d in (build_executive(nav), build_overview(nav), build_saved_objects(nav), build_auth(nav), build_search(nav), build_queries(nav), build_requests(nav)):
        obj = d.build()
        assert obj['id'] == ids[d.key]
        objs.append(obj)
    # Since 0.6.4 the dashboards in the package are the ones exported from Kibana after hand editing, not this script's
    # output. The script still produces a complete starting point; it writes next to the package unless told otherwise,
    # so that a casual run cannot overwrite the edited dashboards.
    global OUT
    if not os.environ.get('UAM_WRITE_PACKAGE'):
        OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'build', 'generated-dashboards')
        print(f'writing to {OUT} (set UAM_WRITE_PACKAGE=1 to overwrite the dashboards shipped in the package)')
    if os.path.isdir(os.path.join(OUT, 'dashboard')):
        shutil.rmtree(os.path.join(OUT, 'dashboard'))
    for obj in objs:
        write(obj)
        print(obj['type'], obj['id'], obj['attributes']['title'], len(json.loads(obj['attributes']['panelsJSON'])), 'panels')


if __name__ == '__main__':
    main()
