<h1 align="center">MicMic</h1>

<p align="center">
  <img src="assets/banner.png" alt="MicMic Banner" width="100%">
</p>

<p align="center">
  Transforme seu celular conectado no Wi-Fi em um microfone virtual para Linux — usando apenas Python 3 e o navegador.
</p>

---

### O que faz

* Cria automaticamente o microfone virtual **`MicMic (Celular)`** no PipeWire / PulseAudio.
* Transmite áudio em tempo real via **HTTPS + WebSocket** sem instalar app no celular.
* Processamento direto no navegador: **Noise Gate**, **Filtro de Voz**, **EQ de 3 bandas**, **Pitch**, **Clipping** e retorno no fone do notebook.

### Interface

<p align="center">
  <img src="assets/screen-main.png" alt="Tela principal" width="260">
  &nbsp;&nbsp;
  <img src="assets/screen-tutorial.png" alt="Modal de tutorial" width="260">
</p>

### Como usar

```bash
python3 micmic.py
```

Abra o endereço `https://<IP>:8443` no celular e selecione **`MicMic (Celular)`** no notebook.
