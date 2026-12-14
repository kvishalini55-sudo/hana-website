import { Component, signal } from '@angular/core';
import { FormsModule } from '@angular/forms';

interface Msg { from: 'bot' | 'me'; text: string; }
const WA = 'https://wa.me/919994576950?text=' + encodeURIComponent('Hello Hana Hair & Skin, I would like to book an appointment.');
const FALL = 'Thank you for your message! I may not have the perfect answer, but our team will. Tap "WhatsApp us" and they will reply personally.';
const RULES: [RegExp, string][] = [
  [/\b(hi|hello|hey|vanakkam)\b/i, 'Hello and welcome to Hana Hair & Skin! 🌿 I can tell you about our services, booking, location or pricing. What would you like to know?'],
  [/servic|treat|scalp|ritual|wellness|style|styling|cut|herbal/i, 'We offer the Herbal Scalp Ritual, a soothing cleanse and massage; the Hair Wellness Treatment, chosen to suit your hair type; and Styling & Finish for a polished look. Our team can recommend the right one for you.'],
  [/book|appoint|slot|reserve|schedule/i, 'Booking is easy: tap the gold calendar button, fill in the Appointment form with your service, date and time, and send it on WhatsApp to us. You can also WhatsApp us anytime.'],
  [/where|locat|address|direction|nanganallur|map/i, 'We are in Nanganallur, Chennai. Message us on WhatsApp for directions and parking help.'],
  [/price|cost|rate|fee|charge|how much/i, 'Prices depend on the treatment and your hair needs. Please WhatsApp us on +91 99945 76950 and our team will share the current pricing.'],
  [/hour|open|close|timing|time|when/i, 'For our current opening hours and available slots, please check with our team on WhatsApp. They will confirm the best time for you.'],
  [/phone|call|whatsapp|contact|number/i, 'You can reach us on WhatsApp or phone at +91 99945 76950.'],
  [/allerg|safe|product|ingredient|sensitive/i, 'Please mention any allergies or sensitivities when you book, so we can choose care that suits you. For medical concerns, we also recommend speaking to your doctor.']];

@Component({ selector: 'app-floating', standalone: true, imports: [FormsModule], template: `
<div class="fl left">
  <a class="fab cal" href="#appointments" title="Book appointment" aria-label="Book appointment">
    <svg viewBox="0 0 24 24"><rect x="3" y="5" width="18" height="16" rx="3"/><path d="M8 3v4M16 3v4M8 14l3 3 5-6"/></svg></a>
  @if (chat()) {
    <div class="chat"><div class="ch"><span>🌿 Hana AI Assistant</span><button (click)="chat.set(false)" aria-label="Close">×</button></div>
      <div class="cb">@for (m of msgs(); track $index) { <p [class]="m.from">{{m.text}}</p> } @if (typing()) { <p class="bot dots"><i></i><i></i><i></i></p> }</div>
      <div class="cq">@for (q of quick; track q) { <button (click)="ask(q)">{{q}}</button> }<a [href]="wa" target="_blank" rel="noopener">WhatsApp us</a></div>
      <form class="ci" (ngSubmit)="send()"><input name="t" [(ngModel)]="text" placeholder="Type your question…" autocomplete="off"><button aria-label="Send">➤</button></form></div>
  }
  <div class="chatrow">
    <button class="fab bot" (click)="toggle()" aria-label="Chat with Hana AI Assistant">
      <svg viewBox="0 0 32 32"><path d="M4 5h14a3 3 0 0 1 3 3v8a3 3 0 0 1-3 3h-7l-5 4v-4H4a3 3 0 0 1-3-3V8a3 3 0 0 1 3-3z"/><path opacity=".65" d="M24 10h4a3 3 0 0 1 3 3v8a3 3 0 0 1-3 3h-1v4l-5-4h-7a3 3 0 0 1-2.6-1.5H19a5 5 0 0 0 5-5z"/></svg>
      @if (badge()) { <i class="badge">1</i> }</button>
    @if (!chat()) { <span class="tip" (click)="toggle()">👋 Chat with Hana AI Assistant!</span> }
  </div>
</div>
<div class="fl right">
  <a class="fab wa" [href]="wa" target="_blank" rel="noopener" aria-label="WhatsApp"><svg viewBox="0 0 32 32" class="wasvg"><path d="M16 3a13 13 0 0 0-11 19.9L3 29l6.3-2A13 13 0 1 0 16 3z" fill="none" stroke="#fff" stroke-width="2"/><path transform="translate(7 7) scale(.75)" fill="#fff" stroke="none" d="M6.6 10.8c1.4 2.8 3.8 5.1 6.6 6.6l2.2-2.2c.3-.3.7-.4 1-.2 1.1.4 2.3.6 3.6.6.6 0 1 .4 1 1V20c0 .6-.4 1-1 1C10.6 21 3 13.4 3 4c0-.6.4-1 1-1h3.5c.6 0 1 .4 1 1 0 1.3.2 2.5.6 3.6.1.3 0 .7-.2 1l-2.3 2.2z"/></svg></a>
  <button class="fab up" [class.show]="top()" (click)="toTop()" aria-label="Back to top"><svg viewBox="0 0 24 24"><path d="M5 15l7-7 7 7"/></svg></button>
</div>` })
export class FloatingComponent {
  wa = WA; chat = signal(false); badge = signal(true); top = signal(false); typing = signal(false); text = '';
  quick = ['Services', 'Book appointment', 'Location', 'Pricing', 'Opening hours'];
  msgs = signal<Msg[]>([{ from: 'bot', text: 'Hello! 👋 Welcome to Hana Hair & Skin. Ask me about our services, booking, location or pricing, or pick a topic below.' }]);
  constructor() { addEventListener('scroll', () => this.top.set(scrollY > 500), { passive: true }); }
  toggle() { this.chat.set(!this.chat()); this.badge.set(false); }
  send() { const t = this.text.trim(); if (t) { this.text = ''; this.ask(t); } }
  ask(q: string) {
    this.msgs.update(m => [...m, { from: 'me', text: q }]); this.typing.set(true); this.scroll();
    const a = (RULES.find(([r]) => r.test(q)) || [0, FALL])[1] as string;
    setTimeout(() => { this.typing.set(false); this.msgs.update(m => [...m, { from: 'bot', text: a }]); this.scroll(); }, 800);
  }
  private scroll() { setTimeout(() => { const b = document.querySelector('.cb'); if (b) b.scrollTop = b.scrollHeight; }, 30); }
  toTop() { scrollTo({ top: 0, behavior: 'smooth' }); }
}
