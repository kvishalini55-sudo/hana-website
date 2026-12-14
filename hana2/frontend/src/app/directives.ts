import { AfterViewInit, Directive, ElementRef, HostListener, Input, NgZone, OnInit, OnDestroy, inject } from '@angular/core';

/** Adds .in when scrolled into view; counts up if [n] given. */
@Directive({ selector: '[appReveal]', standalone: true })
export class RevealDirective implements OnInit, OnDestroy {
  @Input() n?: number; @Input() delay = 0;
  private el = inject(ElementRef<HTMLElement>); private io?: IntersectionObserver;
  ngOnInit() {
    const e: HTMLElement = this.el.nativeElement; e.classList.add('rv'); e.style.transitionDelay = this.delay * .12 + 's';
    this.io = new IntersectionObserver(([en]) => {
      if (!en.isIntersecting) return; e.classList.add('in'); this.io?.disconnect();
      if (this.n) { let i = 0; const t = setInterval(() => { e.textContent = String(++i); if (i >= this.n!) clearInterval(t); }, 1400 / this.n); }
    }, { threshold: .15 });
    this.io.observe(e);
  }
  ngOnDestroy() { this.io?.disconnect(); }
}

/** 3D tilt on hover. */
@Directive({ selector: '[appTilt]', standalone: true })
export class TiltDirective {
  private el = inject(ElementRef<HTMLElement>);
  @HostListener('pointermove', ['$event']) move(e: PointerEvent) {
    if (matchMedia('(hover:none)').matches) return;
    const el: HTMLElement = this.el.nativeElement, r = el.getBoundingClientRect();
    const x = (e.clientX - r.left) / r.width - .5, y = (e.clientY - r.top) / r.height - .5;
    el.style.transform = `perspective(600px) rotateY(${x * 14}deg) rotateX(${-y * 14}deg)`;
  }
  @HostListener('pointerleave') leave() { this.el.nativeElement.style.transform = ''; }
}

/** Splits text into words that rise in (3D) when the heading scrolls into view. Keeps child elements (gold spans). */
@Directive({ selector: '[appSplit]', standalone: true })
export class SplitDirective implements AfterViewInit, OnDestroy {
  private el = inject(ElementRef<HTMLElement>); private io?: IntersectionObserver;
  ngAfterViewInit() {
    const root: HTMLElement = this.el.nativeElement; let i = 0;
    const walk = (node: Node, gold: boolean) => Array.from(node.childNodes).forEach(ch => {
      if (ch.nodeType === 3) {
        const frag = document.createDocumentFragment();
        (ch.textContent || '').split(/(\s+)/).forEach(part => {
          if (!part) return;
          if (/^\s+$/.test(part)) { frag.appendChild(document.createTextNode(' ')); return; }
          const w = document.createElement('span'); w.className = 'w';
          const s = document.createElement('span'); s.className = 'wi' + (gold ? ' gold' : ''); s.style.setProperty('--i', String(i++)); s.textContent = part;
          w.appendChild(s); frag.appendChild(w);
        });
        (ch as ChildNode).replaceWith(frag);
      } else if (ch.nodeType === 1) {
        const e = ch as HTMLElement, g = gold || e.classList.contains('gold'); e.classList.remove('gold'); walk(e, g);
      }
    });
    walk(root, false); root.classList.add('sp');
    this.io = new IntersectionObserver(([en]) => { if (en.isIntersecting) { root.classList.add('in'); this.io?.disconnect(); } }, { threshold: .35 });
    this.io.observe(root);
  }
  ngOnDestroy() { this.io?.disconnect(); }
}

/** Paragraph words light up one by one as you scroll down. */
@Directive({ selector: '[appScrub]', standalone: true })
export class ScrubDirective implements AfterViewInit, OnDestroy {
  private el = inject(ElementRef<HTMLElement>); private zone = inject(NgZone);
  private words: HTMLElement[] = []; private fn = () => this.update();
  ngAfterViewInit() {
    const root: HTMLElement = this.el.nativeElement;
    const walk = (node: Node) => Array.from(node.childNodes).forEach(ch => {
      if (ch.nodeType === 3) {
        const frag = document.createDocumentFragment();
        (ch.textContent || '').split(/(\s+)/).forEach(p => {
          if (!p) return; if (/^\s+$/.test(p)) { frag.appendChild(document.createTextNode(' ')); return; }
          const s = document.createElement('span'); s.className = 'sw'; s.textContent = p; frag.appendChild(s); this.words.push(s);
        });
        (ch as ChildNode).replaceWith(frag);
      } else if (ch.nodeType === 1) walk(ch);
    });
    walk(root);
    this.zone.runOutsideAngular(() => addEventListener('scroll', this.fn, { passive: true })); this.update();
  }
  private update() {
    const r = this.el.nativeElement.getBoundingClientRect(), vh = innerHeight;
    const p = Math.min(1, Math.max(0, (vh * .95 - r.top) / (vh * .35))), n = Math.round(p * this.words.length);
    this.words.forEach((w, i) => w.classList.toggle('on', i < n));
  }
  ngOnDestroy() { removeEventListener('scroll', this.fn); }
}

/** Buttons gently follow the cursor. */
@Directive({ selector: '[appMagnet]', standalone: true })
export class MagnetDirective {
  private el = inject(ElementRef<HTMLElement>);
  @HostListener('pointermove', ['$event']) m(e: PointerEvent) {
    if (matchMedia('(hover:none)').matches) return;
    const el: HTMLElement = this.el.nativeElement, r = el.getBoundingClientRect();
    el.style.transform = `translate(${(e.clientX - r.left - r.width / 2) * .25}px,${(e.clientY - r.top - r.height / 2) * .35}px)`;
  }
  @HostListener('pointerleave') l() { this.el.nativeElement.style.transform = ''; }
}
