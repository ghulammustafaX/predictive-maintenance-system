"""In-memory projections of Stage 1 report results. No storage or KPI queries."""
import csv
import io
from datetime import datetime
from typing import NamedTuple

from fastapi import HTTPException


class Table(NamedTuple):
    name: str
    columns: tuple
    rows: list


def metrics(name, rows):
    return Table(name, ("Metric", "Value", "Unit"), rows)


def page_info(name, page):
    return metrics(name, [("Matching records", page["total"], "records"),
                          ("Offset", page["offset"], "records"),
                          ("Included", len(page["items"]), "records")])


def report_tables(q, data):
    yield metrics("Selection", [
        ("Dataset", q.dataset_id or "All", ""), ("Unit", q.unit_id or "All", ""),
        ("Engine", f"{q.dataset_id}-{int(q.unit_id):03d}" if q.unit_id else "All", ""),
        ("Run", q.run_id or "All", ""), ("Start inclusive", q.start, "UTC"),
        ("End exclusive", q.end, "UTC"), ("Detail limit", q.limit, "records"),
        ("Detail offset", q.offset, "records")])

    if "rul" in data:
        rul = data["rul"]
        if not rul["available"]:
            yield metrics("RUL trends", [("Observations", "No valid predictions", "")])
        else:
            identity = ("Dataset", "Unit", "Run", "Model version")
            series, latest = [], []
            for s in rul["series"]:
                key = (s["dataset_id"], s["unit_id"], s["run_id"], s["model_version"])
                series.append((*key, s["count"], s["average"], s["minimum"], s["stale"]))
                p = s["latest"]
                latest.append((*key, p["timestamp"], p["cycle"], p["rul"], p["change"]))
            yield Table("Engine RUL", identity + ("Points", "Mean cycles", "Min cycles", "Stale"), series)
            point_columns = identity + ("Time UTC", "Cycle", "RUL cycles", "Change cycles")
            yield Table("Latest predictions", point_columns, latest)
            yield Table("Dataset RUL", ("Dataset", "Run", "Model version", "Points", "Mean cycles", "Min cycles"),
                        [(d["dataset_id"], d["run_id"], d["model_version"], d["count"],
                          d["average"], d["minimum"]) for d in rul["datasets"]])
            page = rul["observations"]
            yield page_info("Prediction detail page", page)
            if page["items"]:
                yield Table("Prediction history", point_columns,
                            [(p["dataset_id"], p["unit_id"], p["run_id"], p["model_version"],
                              p["timestamp"], p["cycle"], p["rul"], p["change"]) for p in page["items"]])

    for key, title, unit in (("anomalies", "Anomaly frequency", "events"),
                             ("maintenance", "Maintenance effectiveness", "orders")):
        if key not in data:
            continue
        result = data[key]
        units = {"completion_rate": "fraction", "verification_rate": "fraction",
                 "rejected_reviews": "reviews", "average_duration_minutes": "minutes"}
        scalars, groups = [], []
        if not result["available"]:
            scalars.append(("Coverage", "No matching records", ""))
        for field, value in result.items():
            label = field.replace("_", " ").capitalize()
            if isinstance(value, dict):
                groups.extend((label, k, v) for k, v in sorted(value.items()))
            elif field != "available":
                scalars.append((label, value, units.get(field, unit)))
        yield metrics(title, scalars)
        if groups:
            yield Table(title + " breakdown", ("Dimension", "Category", unit.capitalize()), groups)

    if "model_performance" in data:
        evidence = data["model_performance"]
        if not evidence["available"]:
            yield metrics("Model performance", [("Evidence", evidence.get("reason", "No matching evidence"), "")])
        if "invalid_files" in evidence:
            yield metrics("Evidence quality", [("Invalid files", evidence["invalid_files"], "files")])
        if "items" in evidence:
            yield page_info("Evaluation detail page", evidence)
            for i, item in enumerate(evidence["items"], evidence["offset"] + 1):
                units = {"rmse": "cycles", "mae": "cycles", "sample_count": "windows",
                         "checkpoint_at": "UTC", "evaluated_at": "UTC"}
                yield metrics(f"Evaluation {i}", [(k.upper() if k in ("rmse", "mae") else
                              k.replace("_", " ").capitalize(), v, units.get(k, ""))
                              for k, v in item.items()])


def display(value):
    if value is None:
        return "N/A"
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    return str(value)


def bounded_tables(q, data):
    # Cap free-form identifiers before CSV escaping or PDF layout.
    tables, remaining = [], 2_000_000
    for table in report_tables(q, data):
        for row in table.rows:
            for cell in row:
                length = len(display(cell))
                remaining -= length
                if length > 1024 or remaining < 0:
                    raise HTTPException(422, "Export too large. Narrow the report selection.")
        tables.append(table)
    return tables


def csv_cell(value):
    text = display(value)
    if isinstance(value, str) and (text.lstrip().startswith(("=", "+", "-", "@"))
                                   or text.startswith(("\t", "\r", "\n"))):
        return "'" + text
    return text


def csv_bytes(tables):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(("Section", "Record", "Field", "Value", "Unit"))
    for name, columns, rows in tables:
        for index, row in enumerate(rows, 1):
            if columns == ("Metric", "Value", "Unit"):
                writer.writerow((name, index, row[0], csv_cell(row[1]), row[2]))
            else:
                for field, value in zip(columns, row, strict=True):
                    label, _, unit = field.partition(" ")
                    if unit not in ("cycles", "UTC"):
                        label, unit = field, ""
                    writer.writerow((name, index, label, csv_cell(value), unit))
    return stream.getvalue().encode("utf-8-sig")


def pdf_bytes(title, tables):
    from reportlab.lib.colors import HexColor
    from reportlab.lib.pagesizes import landscape, A4
    from reportlab.pdfgen.canvas import Canvas

    output = io.BytesIO()
    width, height = landscape(A4)
    doc = Canvas(output, pagesize=(width, height), invariant=True)
    doc.setTitle(title)
    doc.setAuthor("PMS")
    margin = 36
    span = width - 2 * margin

    def box(y, size, color):
        doc.setFillColor(HexColor(color))
        doc.rect(margin, y - size, span, size, fill=1, stroke=0)

    def text(x, y, value, size=9, color="#163049", bold=False):
        doc.setFillColor(HexColor(color))
        doc.setFont("Helvetica-Bold" if bold else "Helvetica", size)
        doc.drawString(x, y, value)

    def page():
        if doc.getPageNumber() > 200:
            raise HTTPException(422, "PDF exceeds 200 pages. Narrow the filters or choose CSV.")
        box(height - 26, 3, "#008579")
        text(margin, height - 48, "PMS   /   REPORTING AND ANALYTICS", 9, "#00756D", True)
        text(margin, height - 74, title, 21, bold=True)
        text(width - 115, height - 72, f"PAGE  {doc.getPageNumber():03}", 10, "#496478", True)
        box(35, 1, "#C8D9DE")
        text(margin, 19, "UTC timestamps    /    N/A = unavailable    /    Rates are fractions", 8, "#496478")
        return height - 92

    def lines(value, space, bold):
        # Preserve unbroken identifiers. Escape characters outside the PDF base font.
        font = "Helvetica-Bold" if bold else "Helvetica"
        line, used = "", 0
        for char in display(value).encode("ascii", "backslashreplace").decode("ascii"):
            char = char if char.isprintable() else " "
            advance = doc.stringWidth(char, font, 9)
            if used + advance > space - 14:
                yield line
                line, used = "", 0
            line += char
            used += advance
        yield line

    def draw_row(cells, top, size, background, heading=False):
        box(top, size, background)
        x = margin
        for values, space in zip(cells, widths, strict=True):
            for i, value in enumerate(values):
                text(x + 7, top - 14 - 11*i, value, 9, "#FFFFFF" if heading else "#163049", heading)
            x += space
        return top - size

    y = page()
    for name, columns, rows in tables:
        weights = {"Time UTC": 3, "Model version": 2, "Run": 1.7, "Change cycles": 1.5,
                   "Value": 2.4, "Category": 2.4}
        sizes = [weights.get(c, 1.2) for c in columns]
        widths = [span*s/sum(sizes) for s in sizes]
        header = [list(lines(c, w, True)) for c, w in zip(columns, widths)]
        heading_size = 10 + 11 * max(map(len, header))
        for index, row in enumerate(rows):
            cells = [list(lines(v, w, False)) for v, w in zip(row, widths, strict=True)]
            size = 10 + 11 * max(map(len, cells))
            if size + heading_size + 30 > height - 140:
                raise HTTPException(422, "Row too large for PDF. Choose CSV.")
            new_page = y - size - (heading_size + 30 if index == 0 else 0) < 44
            if new_page:
                doc.showPage()
                y = page()
            if not index or new_page:
                text(margin, y - 17, name + (" (continued)" if index else ""), 12, "#00756D", True)
                y = draw_row(header, y - 26, heading_size, "#193A54", True)
            y = draw_row(cells, y, size, "#EFF5F6" if index % 2 == 0 else "#F9FBFC")
        y -= 7
    doc.save()
    return output.getvalue()
