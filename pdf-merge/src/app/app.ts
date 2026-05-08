import { CommonModule } from '@angular/common';
import { Component, OnDestroy, signal, ChangeDetectorRef } from '@angular/core';
import { FormsModule } from '@angular/forms';
import * as PDFLib from 'pdf-lib';
import { from, of, Subscription, Observable, Subject, throwError } from 'rxjs';
import { catchError, map, mergeMap, switchMap, tap, toArray, timeout } from 'rxjs/operators';

interface PdfUrlEntry {
  url: string;
  status: 'pending' | 'success' | 'error' | 'merging' | 'skipped';
  progress: number; // percentage
  sizeMB?: number;
  errorMessage?: string;
  bytes?: Uint8Array;
}

@Component({
  selector: 'app-root',
  imports: [FormsModule, CommonModule],
  templateUrl: './app.html',
  styleUrl: './app.css',
})
export class App implements OnDestroy {
  protected readonly title = signal('pdf-merge');

  pdfUrls: PdfUrlEntry[] = [];
  mergedPdf: Uint8Array | null = null;
  merging = false;
  mergeProgress = 0;

  // pipeline (download+merge) subscription
  private pipelineSubscription: Subscription | null = null;
  // keep progress subscription separate so clearing/cancelling the pipeline doesn't remove it
  private progressSubscription: Subscription;

  private mergeProgressSubject = new Subject<number>();

  constructor(private cd: ChangeDetectorRef) {
    // Subscribe to merge progress updates (kept separate)
    this.progressSubscription = this.mergeProgressSubject.subscribe((progress) => {
      this.mergeProgress = progress;
      this.cd.detectChanges();
    });
  }

  addPdfUrl() {
    this.pdfUrls.push({ url: '', status: 'pending', progress: 0 });
  }

  removePdf(index: number) {
    this.pdfUrls.splice(index, 1);
  }

  clearAll() {
    this.pdfUrls = [];
    this.mergedPdf = null;
    this.mergeProgress = 0;
    this.merging = false;

    // Cancel any ongoing pipeline (but keep progress subscriber active)
    if (this.pipelineSubscription) {
      this.pipelineSubscription.unsubscribe();
      this.pipelineSubscription = null;
    }

    this.cd.detectChanges(); 
  }

  /**
   * --- [RxJS] Main Merge Pipeline ---
   * This is the entry point that kicks off the reactive stream.
   */
  mergePdfs() {
    if (this.merging) return;

    this.merging = true;
    this.mergeProgress = 0;
    this.mergedPdf = null;

    // Reset statuses for retrying
    this.pdfUrls.forEach((entry) => {
      entry.status = 'pending';
      entry.progress = 0;
      entry.errorMessage = undefined;
      entry.bytes = undefined;
    });

    const downloadPipeline$ = from(this.pdfUrls).pipe(
      // 1. Download PDFs in parallel (concurrency of 5)
      mergeMap((entry) => this.downloadPdf$(entry), 5),
      // 2. Wait for all downloads to finish, then collect results
      toArray(),
      // 3. Pass the collected entries to the merge function
      switchMap((entries) => {
        const validEntries = entries.filter((e) => e.status === 'success');
        if (validEntries.length < 2) {
          return throwError(
            () => new Error('Need at least two successfully downloaded PDFs to merge.')
          );
        }
        // Wrap the async merge logic in an Observable
        return from(this.performMergeLogic(validEntries));
      }),
      // 4. Tap the final result for logging (optional)
      tap((mergedBytes) => {
        console.log(`Merge complete. Final size: ${mergedBytes.length} bytes`);
      })
    );

    // keep a reference to this pipeline so it can be cancelled independently
    this.pipelineSubscription = downloadPipeline$.subscribe({
      next: (mergedBytes) => {
        this.mergedPdf = mergedBytes;
        this.merging = false;
        this.mergeProgress = 100;
        this.pipelineSubscription = null;
        this.cd.detectChanges(); 
      },
      error: (err) => {
        console.error('Merge pipeline failed:', err);
        // Use a modal/toast here instead of alert in a real app
        alert(`Merge failed: ${err?.message ?? String(err)}`);
        this.merging = false;
        this.pipelineSubscription = null;
        this.cd.detectChanges(); 
      },
    });
  }

  /**
   * --- [RxJS] Download an individual PDF ---
   * Returns an Observable that emits the updated PdfUrlEntry upon completion.
   */
  private downloadPdf$(entry: PdfUrlEntry): Observable<PdfUrlEntry> {
    entry.status = 'pending';
    // Use `from()` to convert the promise from fetchPdfWithProgress into an Observable
    return from(this.fetchPdfWithProgress(entry)).pipe(
      timeout(30000), // 30-second timeout for each download
      map((bytes) => {
        // Success case
        entry.bytes = bytes;
        entry.status = 'success';
        return entry;
      }),
      catchError((err: any) => {
        // Error case
        entry.status = 'error';
        entry.errorMessage = err?.message || 'Download failed';
        // Return `of(entry)` to allow the main pipeline to continue with other files
        return of(entry);
      })
    );
  }

  /**
   * --- [Promise] Download single PDF with streaming progress ---
   * This function is kept from your original code as it works well.
   * It is wrapped by `downloadPdf$` to be used in the RxJS pipeline.
   */
  private async fetchPdfWithProgress(entry: PdfUrlEntry): Promise<Uint8Array> {
    const response = await fetch(entry.url, { credentials: 'omit' });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);

    const contentLength = Number(response.headers.get('Content-Length')) || 0;
    const reader = response.body?.getReader();
    const chunks: BlobPart[] = [];
    let received = 0;

    if (!reader) throw new Error('No readable stream');

    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        console.log(`[${entry.url}] Stream finished.`);
        break;
      }
      if (value) {
        chunks.push(value);
        // value might be Uint8Array
        received += (value as Uint8Array).length ?? 0;
        if (contentLength) {
          entry.progress = Math.round((received / contentLength) * 100);
        } else {
          // Fallback progress if no content length
          entry.progress = Math.min(100, entry.progress + 10);
        }
      } else {
        console.warn(`[${entry.url}] Received no value, but stream not done.`);
      }
    }

    const blob = new Blob(chunks);
    entry.sizeMB = +(blob.size / (1024 * 1024)).toFixed(2);
    const buffer = await blob.arrayBuffer();
    return new Uint8Array(buffer);
  }

  /**
   * --- [Promise] PDF Merging Logic ---
   * This is wrapped in an Observable by `mergePdfs`
   * CRITICAL FIX: The try/catch is *inside* the loop to handle corrupt PDFs.
   */
  private async performMergeLogic(validEntries: PdfUrlEntry[]): Promise<Uint8Array> {
    console.log(`Starting merge of ${validEntries.length} valid PDFs.`);
    this.mergeProgressSubject.next(0);

    const merged = await PDFLib.PDFDocument.create();
    let pagesCopied = 0;

    for (let i = 0; i < validEntries.length; i++) {
      const entry = validEntries[i];
      entry.status = 'merging';

      try {
        console.log(`Loading PDF ${i + 1}/${validEntries.length}: ${entry.url}`);
        // Load the PDF, ignoring encryption as a precaution
        const src = await PDFLib.PDFDocument.load(entry.bytes!, {
          ignoreEncryption: true,
        });

        const copiedPages = await merged.copyPages(src, src.getPageIndices());
        copiedPages.forEach((page) => merged.addPage(page));

        pagesCopied += copiedPages.length;
        entry.status = 'success'; // Mark as merged
        console.log(`Successfully loaded PDF ${i + 1}/${validEntries.length}`);
      } catch (error) {
        console.error(`Error loading or merging PDF: ${entry.url}. Skipping this file.`, error);
        entry.status = 'skipped'; // Use 'skipped' or 'error'
        entry.errorMessage = 'Failed to load (corrupt/encrypted?)';
      }

      // Update progress
      this.mergeProgressSubject.next(Math.round(((i + 1) / validEntries.length) * 100));
    }

    if (pagesCopied === 0) {
      throw new Error('No pages could be merged. All valid PDFs might be corrupt or unreadable.');
    }

    console.log('Saving merged document...');
    return merged.save();
  }

  /** --- Post-merge actions --- */
  viewMergedPdf() {
    if (!this.mergedPdf) return;
    // Convert the Uint8Array to a concrete ArrayBuffer slice to satisfy TypeScript's BlobPart types
    const arrayBuffer = this.mergedPdf.buffer.slice(
      this.mergedPdf.byteOffset,
      this.mergedPdf.byteOffset + this.mergedPdf.byteLength
    ) as ArrayBuffer;

    const blob = new Blob([arrayBuffer], { type: 'application/pdf' });
    const url = URL.createObjectURL(blob);
    window.open(url, '_blank');
  }

  downloadMergedPdf() {
    if (!this.mergedPdf) return;
    // Convert the Uint8Array to a concrete ArrayBuffer slice to satisfy TypeScript's BlobPart types
    const arrayBuffer = this.mergedPdf.buffer.slice(
      this.mergedPdf.byteOffset,
      this.mergedPdf.byteOffset + this.mergedPdf.byteLength
    ) as ArrayBuffer;

    const blob = new Blob([arrayBuffer], { type: 'application/pdf' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = 'merged.pdf';
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
  }

  ngOnDestroy() {
    // clean up both pipeline and progress subscriptions
    if (this.pipelineSubscription) {
      this.pipelineSubscription.unsubscribe();
      this.pipelineSubscription = null;
    }
    this.progressSubscription.unsubscribe();
  }
}
