import { Component, HostListener, OnInit, signal } from '@angular/core';
import { HeroComponent } from './hero.component';
import { AboutComponent } from './about.component';
import { WhyComponent } from './why.component';
import { Crown3dComponent } from './crown3d.component';
import { ServicesComponent } from './services.component';
import { LooksComponent } from './looks.component';
import { GalleryComponent } from './gallery.component';
import { BookingComponent } from './booking.component';
import { FaqComponent } from './faq.component';
import { ContactComponent } from './contact.component';
import { MagnetDirective } from './directives';
import { FloatingComponent } from './floating.component';

@Component({ selector: 'app-root', standalone: true, imports: [HeroComponent, AboutComponent, WhyComponent, Crown3dComponent, ServicesComponent, LooksComponent, GalleryComponent, BookingComponent, FaqComponent, ContactComponent, FloatingComponent, MagnetDirective], template: `
<div id="pre" [class.go]="!loading()"><img src="assets/logo.jpg" alt="Hana logo"></div>
<div id="bar" [style.width.%]="progress()"></div>
<div id="glow" [style.transform]="glow()"></div>
<nav id="nav" [class.s]="scrolled()"><a href="#home"><img src="assets/logo.jpg" alt="Hana Hair & Skin"></a>
<ul id="menu" [class.o]="menuOpen()">@for (l of links; track l.id) { <li><a [href]="'#' + l.id" [class.on]="active() === l.id" (click)="menuOpen.set(false)">{{l.t}}</a></li> }</ul>
<div class="pills"><a class="pill" appMagnet href="#contact">Locations</a><a class="pill gl" appMagnet href="#appointments">Make An Appointment</a></div>
<button id="burger" [class.x]="menuOpen()" (click)="menuOpen.set(!menuOpen())" aria-label="Menu"><i></i><i></i><i></i></button></nav>
<main><app-hero/><app-about/><app-why/><app-crown3d/><app-services/><app-looks/><app-gallery/><app-booking/><app-faq/><app-contact/></main>
<app-floating/>
<footer><img src="assets/logo.jpg" alt="Hana"><p>Hana Hair &amp; Skin · Nanganallur, Chennai</p><p>WhatsApp / Call: <a href="tel:+919994576950" style="margin:0">+91 99945 76950</a></p>
<p><a href="#">Instagram</a><a href="#">Facebook</a><a href="#">WhatsApp</a></p><p style="opacity:.5;font-size:.8rem">© 2026 Hana Hair &amp; Skin by Rays</p></footer>` })
export class AppComponent implements OnInit {
  links = [['home', 'Home'], ['about', 'About Us'], ['services', 'Services'], ['gallery', 'Gallery'], ['appointments', 'Appointments'], ['faqs', 'FAQs'], ['contact', 'Contact']].map(([id, t]) => ({ id, t }));
  active = signal('home');
  loading = signal(true); progress = signal(0); scrolled = signal(false); menuOpen = signal(false); glow = signal('');
  ngOnInit() { setTimeout(() => this.loading.set(false), 1500); }
  @HostListener('window:scroll') onScroll() {
    const y = scrollY, h = document.body.scrollHeight - innerHeight;
    this.progress.set(h > 0 ? y / h * 100 : 0); this.scrolled.set(y > 60);
    let c = 'home'; document.querySelectorAll<HTMLElement>('section[id],header[id]').forEach(s => { if (s.offsetTop - 200 <= y) c = s.id; }); this.active.set(c);
    const par = document.getElementById('par'); if (par) par.style.transform = `translateY(${y * .25}px)`;
  }
  @HostListener('window:pointermove', ['$event']) onMove(e: PointerEvent) { this.glow.set(`translate(${e.clientX}px,${e.clientY}px)`); }
}
