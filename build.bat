@echo off
cd /d "%~dp0"
if exist build rmdir /s /q build
if exist dist rmdir /s /q dist
if exist YesilEkran-ZM.spec del YesilEkran-ZM.spec

pyinstaller --onefile --name YesilEkran-ZM --icon "YesilEkran-ZM.ico" ^
  --paths "matriks-wrapper-main\src" ^
  --collect-all matriks_wrapper ^
  --collect-all playwright ^
  --hidden-import matriks_bridge ^
  --hidden-import websockets ^
  --hidden-import yaml ^
  --hidden-import requests ^
  --hidden-import google.protobuf ^
  --add-data "YesilEkran-ZM.html;." ^
  --add-data "matriks-wrapper-main;_bundled\matriks-wrapper-main" ^
  pinechart_server.py

echo.
echo Bitti: dist\YesilEkran-ZM.exe
pause
