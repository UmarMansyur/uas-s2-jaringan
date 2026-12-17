"""Membuat tiga dokumen Word dengan tata letak acuan PDF originals.

Program memakai isi revisi dan tidak membuat atau mengubah PDF.
"""
import re

from docx import Document
from docx.enum.style import WD_STYLE_TYPE
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_TAB_ALIGNMENT, WD_TAB_LEADER
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

from covid_etl.reports import content

from covid_etl.config import BASE_DIR as ROOT
TEAM = ["Gregorius Aldi Bagaskoro (26051905017)",
        "Muhammad Umar Mansyur (26051905003)",
        "Batari Wahyu Pangesti (26051905021)"]
TITLE = ("AGGREGATOR DATA COVID-19: RANCANGAN PIPELINE ETL\n"
         "TERJADWAL DENGAN RABBITMQ TOPIC EXCHANGE")


def element(tag, **attributes):
    item = OxmlElement('w:' + tag)
    for key, value in attributes.items():
        item.set(qn('w:' + key), str(value))
    return item


def font(style, size=12, bold=False):
    style.font.name = 'Times New Roman'
    style.font.size = Pt(size)
    style.font.bold = bold
    style.font.color.rgb = RGBColor(0, 0, 0)
    fonts = style.element.get_or_add_rPr().get_or_add_rFonts()
    for attribute in ['asciiTheme', 'hAnsiTheme', 'eastAsiaTheme', 'cstheme']:
        fonts.attrib.pop(qn('w:' + attribute), None)
    for attribute in ['ascii', 'hAnsi', 'eastAsia', 'cs']:
        fonts.set(qn('w:' + attribute), 'Times New Roman')


def field(paragraph, instruction, cached=''):
    paragraph.add_run()._r.append(element('fldChar', fldCharType='begin'))
    text = element('instrText')
    text.set(qn('xml:space'), 'preserve')
    text.text = ' ' + instruction + ' '
    paragraph.add_run()._r.append(text)
    paragraph.add_run()._r.append(element('fldChar', fldCharType='separate'))
    if cached:
        paragraph.add_run(cached)
    paragraph.add_run()._r.append(element('fldChar', fldCharType='end'))


def setup():
    document = Document()
    section = document.sections[0]
    section.page_width, section.page_height = Cm(21), Cm(29.7)
    section.top_margin = section.bottom_margin = Cm(2.54)
    section.left_margin = section.right_margin = Cm(2.54)
    section.header_distance = section.footer_distance = Cm(1.25)
    normal = document.styles['Normal']
    font(normal)
    normal.paragraph_format.line_spacing = 1.15
    normal.paragraph_format.left_indent = Cm(.635)
    normal.paragraph_format.space_after = Pt(8)
    normal.paragraph_format.widow_control = True
    for name in ['Heading 1', 'Heading 2', 'Heading 3']:
        style = document.styles[name]
        font(style, bold=True)
        fmt = style.paragraph_format
        fmt.left_indent = Cm(0)
        fmt.first_line_indent = Cm(0)
        fmt.line_spacing = 1.0
        fmt.keep_with_next = True
        fmt.keep_together = True
        fmt.space_before, fmt.space_after = Pt(12), Pt(4)
    chapter = document.styles['Heading 1'].paragraph_format
    chapter.alignment = WD_ALIGN_PARAGRAPH.CENTER
    chapter.page_break_before = True
    chapter.space_before, chapter.space_after = Pt(0), Pt(20)
    for name in ['Front Title', 'Cover', 'Table Text', 'Code Block', 'Reference Entry']:
        style = document.styles.add_style(name, WD_STYLE_TYPE.PARAGRAPH)
        style.base_style = normal
        font(style)
    front = document.styles['Front Title']
    font(front, bold=True)
    front.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.CENTER
    front.paragraph_format.left_indent = Cm(0)
    front.paragraph_format.space_after = Pt(18)
    front.paragraph_format.page_break_before = True
    cover = document.styles['Cover'].paragraph_format
    cover.alignment = WD_ALIGN_PARAGRAPH.CENTER
    cover.left_indent = Cm(0)
    cover.line_spacing = 1
    cover.space_after = Pt(0)
    table = document.styles['Table Text']
    font(table, 10.5)
    table.paragraph_format.left_indent = Cm(0)
    table.paragraph_format.space_after = Pt(0)
    table.paragraph_format.line_spacing = 1.05
    code = document.styles['Code Block']
    code.font.name, code.font.size = 'Courier New', Pt(8.5)
    code.paragraph_format.left_indent = Cm(.635)
    code.paragraph_format.line_spacing = 1.0
    code.paragraph_format.keep_together = True
    reference = document.styles['Reference Entry'].paragraph_format
    reference.left_indent = Cm(.75)
    reference.first_line_indent = Cm(-.75)
    reference.line_spacing = 1.0
    reference.space_after = Pt(8)
    caption = document.styles['Caption']
    font(caption, 11, bold=True)
    caption.font.italic = False
    caption.paragraph_format.left_indent = Cm(0)
    caption.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.CENTER
    caption.paragraph_format.line_spacing = 1.0
    caption.paragraph_format.space_before = Pt(6)
    caption.paragraph_format.space_after = Pt(3)
    for level in [1, 2]:
        name = f'TOC {level}'
        style = document.styles.add_style(name, WD_STYLE_TYPE.PARAGRAPH)
        style.base_style = normal
        font(style, 11, bold=(level == 1))
        style.paragraph_format.left_indent = Cm(0 if level == 1 else .5)
        style.paragraph_format.space_after = Pt(5)
        style.paragraph_format.line_spacing = 1
        style.paragraph_format.tab_stops.add_tab_stop(Cm(15.8), WD_TAB_ALIGNMENT.RIGHT, WD_TAB_LEADER.DOTS)
    footer = section.footer.paragraphs[0]
    footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
    footer.paragraph_format.left_indent = Cm(0)
    footer.paragraph_format.space_after = Pt(0)
    field(footer, 'PAGE', '1')
    for run in footer.runs:
        run.font.name, run.font.size = 'Times New Roman', Pt(9)
    settings = document.settings.element
    settings.append(element('updateFields', val='true'))
    settings.append(element('defaultTabStop', val='360'))
    document.core_properties.author = 'Kelompok 1 — Magister Informatika UNESA'
    document.core_properties.subject = 'Komputasi Berbasis Jaringan — ETL COVID-19 dan Flower'
    return document


def cover(document, report):
    def centered(text, size=14, bold=False, italic=False, before=0, after=0):
        paragraph = document.add_paragraph(style='Cover')
        paragraph.paragraph_format.space_before = Pt(before)
        paragraph.paragraph_format.space_after = Pt(after)
        run = paragraph.add_run(text)
        run.font.size, run.font.bold, run.font.italic = Pt(size), bold, italic
        return paragraph
    kind = report.kind
    centered(f'{kind} TUGAS AKHIR SEMESTER (UAS)\nMATA KULIAH KOMPUTASI BERBASIS JARINGAN', 16, True)
    logo = centered('', before=65, after=63)
    logo.add_run().add_picture(str(ROOT / 'reports/assets/unesa_logo.png'), width=Cm(6))
    centered(TITLE, 14, True)
    centered('Studi Kasus: Data COVID-19 Indonesia dan Global (2020–2024)', 14, italic=True)
    centered('Disusun untuk memenuhi tugas Ujian Akhir Semester (UAS)\nMata Kuliah Komputasi Berbasis Jaringan', 12, before=24)
    centered('\n'.join(TEAM), 14, True, before=46)
    centered('PROGRAM STUDI MAGISTER INFORMATIKA\nUNIVERSITAS NEGERI SURABAYA\n2026', 14, True, before=60)


def ordered_blocks(blocks):
    # Dokumen originals meletakkan daftar pustaka sebelum lampiran.
    appendix = next((i for i, (kind, text) in enumerate(blocks)
                     if kind == 'heading' and text.startswith('LAMPIRAN')), None)
    bibliography = next(i for i, (kind, text) in enumerate(blocks)
                        if kind == 'heading' and text == 'DAFTAR PUSTAKA')
    if appendix is None or appendix > bibliography:
        return blocks
    return blocks[:appendix] + blocks[bibliography:] + blocks[appendix:bibliography]


def table_title(headers, previous):
    if 'Binding key' in headers:
        return 'Queue, binding key, dan pekerjaan yang diterima'
    if 'Speedup' in headers:
        return 'Hasil benchmark Celery mode replay pada 24 job'
    if 'p50 ms' in headers:
        return 'Throughput dan latency pada eksperimen E1'
    if 'Job selesai' in headers:
        return 'Hasil penyelesaian job Celery'
    if 'Sumber' in headers and 'Durasi (s)' in headers:
        return 'Durasi job pada setiap tahap pipeline'
    if 'Indikator' in headers:
        return 'Ringkasan hasil satu batch ETL'
    if 'Komponen' in headers:
        return 'Status capaian implementasi sistem'
    if 'Aspek' in headers:
        return 'Kriteria penerimaan dan evaluasi sistem'
    return re.sub(r'^\d+\.\d+\s+', '', previous)


def caption(document, label, number, title):
    paragraph = document.add_paragraph(style='Caption')
    paragraph.add_run(label + ' ')
    field(paragraph, f'SEQ {label} \\* ARABIC', str(number))
    paragraph.add_run('. ' + title)
    return paragraph


def add_table(document, headers, rows):
    count = len(headers)
    weights = [1] * count
    if count == 2:
        weights = [1, 3]
    elif count == 3 and headers[0] == 'Queue':
        weights = [1.2, 1.3, 2.7]
    table = document.add_table(rows=1, cols=count)
    table.style = 'Table Grid'
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    widths = [Cm(15.5 * weight / sum(weights)) for weight in weights]
    for column, width in zip(table.columns, widths):
        column.width = width
    for index, value in enumerate(headers):
        table.rows[0].cells[index].text = value
    for values in rows:
        for cell, value in zip(table.add_row().cells, values):
            cell.text = str(value)
    table.rows[0]._tr.get_or_add_trPr().append(element('tblHeader'))
    for row_index, row in enumerate(table.rows):
        row._tr.get_or_add_trPr().append(element('cantSplit'))
        for column_index, cell in enumerate(row.cells):
            cell.width = widths[column_index]
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
            properties = cell._tc.get_or_add_tcPr()
            margins = element('tcMar')
            for side in ['top', 'bottom', 'left', 'right']:
                margins.append(element(side, w='70', type='dxa'))
            properties.append(margins)
            if row_index == 0:
                properties.append(element('shd', fill='FFC000', val='clear'))
            for paragraph in cell.paragraphs:
                paragraph.style = document.styles['Table Text']
                paragraph.paragraph_format.keep_with_next = row_index == 0
                paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER if row_index == 0 else WD_ALIGN_PARAGRAPH.LEFT
                for run in paragraph.runs:
                    run.bold = row_index == 0
    document.add_paragraph().paragraph_format.space_after = Pt(0)


def write_word(report):
    document = setup()
    document.core_properties.title = report.kind + ' UAS — Aggregator Data COVID-19'
    cover(document, report)
    document.add_paragraph('DAFTAR ISI', 'Front Title')
    field(document.add_paragraph(), 'TOC \\o "1-2" \\h \\z \\u', 'Daftar isi')
    if any(kind == 'table' for kind, _ in report.blocks):
        document.add_paragraph('DAFTAR TABEL', 'Front Title')
        field(document.add_paragraph(), 'TOC \\h \\z \\c "Tabel"', 'Daftar tabel')
    if any(kind == 'image' for kind, _ in report.blocks):
        document.add_paragraph('DAFTAR GAMBAR', 'Front Title')
        field(document.add_paragraph(), 'TOC \\h \\z \\c "Gambar"', 'Daftar gambar')
    chapter = subsection = tables = figures = 0
    previous_heading = ''
    appendix = False
    for kind, value in ordered_blocks(report.blocks):
        if kind == 'heading':
            match = re.match(r'BAB ([IVX]+)\.\s*(.+)', value)
            if match:
                chapter += 1
                subsection = 0
                label = f'BAB {match[1]}.\n{match[2]}'
            else:
                label = value.replace('LAMPIRAN. ', 'LAMPIRAN\n')
            appendix = value.startswith('LAMPIRAN')
            if appendix:
                subsection = 0
            document.add_paragraph(label, 'Heading 1')
        elif kind == 'sub':
            subsection += 1
            title = re.sub(r'^\d+\.\d+\s+', '', value)
            title = title[:1].upper() + title[1:]
            previous_heading = title
            prefix = f'A.{subsection}' if appendix else f'{chapter}.{subsection}'
            document.add_paragraph(f'{prefix}. {title}', 'Heading 2')
        elif kind == 'p':
            paragraph = document.add_paragraph(value)
            paragraph.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
        elif kind == 'reference':
            paragraph = document.add_paragraph(value, 'Reference Entry')
            paragraph.alignment = WD_ALIGN_PARAGRAPH.LEFT
        elif kind == 'table':
            headers, rows = value
            tables += 1
            paragraph = caption(document, 'Tabel', tables, table_title(headers, previous_heading))
            paragraph.paragraph_format.keep_with_next = True
            add_table(document, headers, rows)
        elif kind == 'image':
            path, title = value
            figures += 1
            paragraph = document.add_paragraph()
            paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
            paragraph.paragraph_format.left_indent = Cm(0)
            paragraph.paragraph_format.keep_with_next = True
            # Gambar tetap berada dalam area cetak dan dapat diperbesar di Word.
            paragraph.add_run().add_picture(str(ROOT / path), width=Cm(15.5))
            title = re.sub(r'^Gambar\.\s*', '', title)
            caption(document, 'Gambar', figures, title)
        elif kind == 'code':
            paragraph = document.add_paragraph(value.strip(), 'Code Block')
            paragraph._p.get_or_add_pPr().append(element('shd', fill='F2F2F2', val='clear'))
    path = ROOT / 'docs' / (report.name + '.docx')
    document.save(path)
    print(path)


def main():
    content.build_reports(write_word)


if __name__ == '__main__':
    main()
