from __future__ import annotations

from datetime import datetime
from pathlib import Path
import tkinter as tk
from tkinter import filedialog, messagebox, simpledialog, ttk

from ..cdx.media_formats import MEDIA_KINDS
from ..utils import normalize_cdx_date


class MediaDiscoveryDialog(simpledialog.Dialog):
    def __init__(self, parent, previous=None):
        self.previous = previous or ("", "", "1996", str(datetime.now().year))
        super().__init__(parent, "Index media URLs from a domain list")

    def body(self, master):
        source, kind, start, end = self.previous
        self.source = tk.StringVar(master, value=source)
        self.kind = tk.StringVar(master, value=kind)
        self.start = tk.StringVar(master, value=start)
        self.end = tk.StringVar(master, value=end)
        ttk.Label(master, text="Domain list (.txt)").grid(row=0, column=0, sticky="w")
        entry = ttk.Entry(master, textvariable=self.source, width=48)
        entry.grid(row=1, column=0, columnspan=2, sticky="ew")
        ttk.Button(master, text="Browse…", command=self.browse).grid(row=1, column=2, padx=(8, 0))
        ttk.Label(master, text="Use one *.example.com/* entry per line.\nCDX candidates append to indexed_urls.txt. Duplicates are possible.").grid(
            row=2, column=0, columnspan=3, sticky="w", pady=(4, 12))
        for column, media_kind in enumerate(MEDIA_KINDS):
            ttk.Radiobutton(master, text=media_kind.capitalize(), variable=self.kind, value=media_kind).grid(
                row=3, column=column, sticky="w")
        for column, label, variable in ((0, "From", self.start), (1, "To", self.end)):
            ttk.Label(master, text=label).grid(row=4, column=column, sticky="w", pady=(12, 0))
            ttk.Entry(master, textvariable=variable, width=16).grid(row=5, column=column, sticky="w")
        return entry

    def buttonbox(self):
        frame = ttk.Frame(self, padding=8)
        ttk.Button(frame, text="Start", command=self.ok).pack(side="left", padx=4)
        ttk.Button(frame, text="Cancel", command=self.cancel).pack(side="left", padx=4)
        frame.pack(anchor="e")
        self.bind("<Return>", self.ok)
        self.bind("<Escape>", self.cancel)

    def browse(self):
        source = filedialog.askopenfilename(parent=self, title="Select the domain list",
                                            filetypes=[("Text files", "*.txt")])
        if source:
            self.source.set(source)

    def validate(self):
        try:
            path = Path(self.source.get().strip()).expanduser()
            kind = self.kind.get()
            start, end = self.start.get().strip(), self.end.get().strip()
            if path.suffix.casefold() != ".txt" or not path.is_file():
                raise ValueError("Choose an existing .txt domain list.")
            if kind not in MEDIA_KINDS:
                raise ValueError("Choose Images or Videos.")
            if normalize_cdx_date(start, end=False) > normalize_cdx_date(end, end=True):
                raise ValueError("The start date must be on or before the end date.")
        except (OSError, ValueError) as exc:
            messagebox.showerror(self.title(), str(exc), parent=self)
            return False
        self.result = path, kind, start, end
        return True
