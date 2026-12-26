import type { AppLocale } from "./locales";

/** Texts of the database copy, a part of STRINGS. */
export const DATABASE_COPY_STRINGS: Record<AppLocale, Record<string, string>> = {
  en: {
    "settings.item.databaseCopy": "Database copy",
    "dbCopy.title": "Database copy",
    "dbCopy.desc":
      "Teldrive can send an encrypted copy of its database to another machine every day. Without the database, nobody can put the files in Telegram together again.",
    "dbCopy.ownerOnly": "Only for the owner of this installation",
    "dbCopy.ownerOnlyDesc":
      "A copy holds the data of all users and the keys of the server. Administrators cannot use this page either.",
    "dbCopy.loading": "Loading the database copy",
    "dbCopy.loadFailed": "The database copy could not be loaded",
    "dbCopy.hold": "The background workers are off",
    "dbCopy.holdText":
      "This database was restored on {restored} from a copy of {copied}. No daily copies are made until the workers run again. Check your files first, then run this command on the server and start Teldrive again:",
    "dbCopy.keyChanged": "The other machine shows another host key",
    "dbCopy.keyChangedText":
      "Teldrive sends no copy there. Either the machine was set up anew, or somebody stands between the two machines and pretends to be it. Accept the new key only if you know why it changed.",
    "dbCopy.keyTrusted": "Trusted host key",
    "dbCopy.keyShown": "Shown now",
    "dbCopy.keyAccept": "Accept a new host key",
    "dbCopy.keyAcceptMsg":
      "Teldrive forgets the trusted key, and the daily copy goes off. It then tests the connection and shows you the new key, so that you can compare it before you trust it.",
    "dbCopy.keyAcceptConfirm": "Forget and test",
    "dbCopy.daily": "Daily copy",
    "dbCopy.dailyOff": "Off. Nothing is sent until you turn it on.",
    "dbCopy.dailyOn": "On, every day at {time}.",
    "dbCopy.needTarget": "First fill in “Other machine” and save.",
    "dbCopy.needPassword": "First set the password of the copies and save.",
    "dbCopy.needTest": "First test the connection and trust the machine.",
    "dbCopy.lastGood": "Last good copy: {date}",
    "dbCopy.noGood": "There is no good copy yet.",
    "dbCopy.turnedOn": "The daily copy is on",
    "dbCopy.turnedOff": "The daily copy is off",
    "dbCopy.machine": "Other machine",
    "dbCopy.machineDesc":
      "A computer or NAS with SSH, not this server. Teldrive signs in with its own key, never with a password.",
    "dbCopy.host": "Host",
    "dbCopy.hostHint": "Name or address, without sftp://",
    "dbCopy.port": "Port",
    "dbCopy.portBad": "A number from 1 to 65535.",
    "dbCopy.user": "User",
    "dbCopy.folder": "Folder",
    "dbCopy.folderHint": "It must exist already, for example /srv/teldrive-copies",
    "dbCopy.publicKey": "Key of Teldrive",
    "dbCopy.publicKeyHint":
      "Add this line to ~/.ssh/authorized_keys of this user on the other machine.",
    "dbCopy.copyKey": "Copy the key",
    "dbCopy.keyCopied": "Key copied",
    "dbCopy.keyCopyFailed": "The key could not be copied",
    "dbCopy.targetWarn":
      "With another machine, user or folder the daily copy goes off. Test the connection and turn it on again.",
    "dbCopy.password": "Password of the copies",
    "dbCopy.passwordWarn":
      "Nobody can open a copy without this password, not even Teldrive. Write it down and keep it outside this server.",
    "dbCopy.passwordIsSet":
      "A password is set. Leave both fields empty to keep it. Older copies keep the password they were made with.",
    "dbCopy.passwordNone": "No password is set yet.",
    "dbCopy.passwordNew": "New password",
    "dbCopy.passwordRepeat": "Repeat the password",
    "dbCopy.passwordShort": "At least 12 characters.",
    "dbCopy.passwordDiffers": "The two passwords are not the same.",
    "dbCopy.schedule": "Schedule",
    "dbCopy.time": "Time of day",
    "dbCopy.timeBad": "Choose a time.",
    "dbCopy.timeHint": "Your local time ({zone}). It moves by an hour when the clocks change.",
    "dbCopy.kept": "Copies kept",
    "dbCopy.keptDesc": "The newest {count}. Teldrive removes only its own older copies.",
    "dbCopy.save": "Save",
    "dbCopy.saved": "Settings saved",
    "dbCopy.saveFailed": "The settings could not be saved",
    "dbCopy.unsaved": "Save your changes first.",
    "dbCopy.connection": "Connection",
    "dbCopy.connectionDesc":
      "The test signs in, writes a small file, reads it back and removes it.",
    "dbCopy.test": "Test the connection",
    "dbCopy.testGood": "The connection works.",
    "dbCopy.testFree": "Free space there: {size}.",
    "dbCopy.tested": "Last good test: {date}",
    "dbCopy.neverTested": "These settings have not been tested yet.",
    "dbCopy.testFailed": "The test failed",
    "dbCopy.compare": "Compare this fingerprint before you trust the machine",
    "dbCopy.compareText":
      "The connection works, but Teldrive does not know this machine yet. Run this command on the other machine itself. One line must show the same fingerprint. If none does, do not trust it: another machine has answered.",
    "dbCopy.fingerprint": "Fingerprint",
    "dbCopy.command": "Command",
    "dbCopy.trust": "It is the same, trust this machine",
    "dbCopy.nowTrusted": "This machine is trusted now. You can turn the daily copy on.",
    "dbCopy.copies": "Copies",
    "dbCopy.copiesDesc":
      "A copy counts as good only after Teldrive has read it back from the other machine and checked it.",
    "dbCopy.copyNow": "Copy now",
    "dbCopy.copyNowDesc": "Sends a copy to the other machine at once.",
    "dbCopy.started": "The copy has started",
    "dbCopy.startFailed": "The copy could not be started",
    "dbCopy.downloadFailed": "The copy could not be downloaded",
    "errors.workersHeld":
      "This database was restored from a copy. Teldrive deletes nothing in Telegram until you have checked your files and run “teldrive resume-workers” on the server.",
    "dbCopy.download": "Download a copy",
    "dbCopy.downloadDesc":
      "A fresh copy for this device, encrypted with the same password. If the download breaks off, the file cannot be used.",
    "dbCopy.running": "A copy is being made",
    "dbCopy.preparing": "Reading the database",
    "dbCopy.sending": "Sent: {size}",
    "dbCopy.checking": "Checking what arrived: {size} of {total}",
    "dbCopy.none": "No copy has been made yet.",
    "dbCopy.colTime": "Time",
    "dbCopy.colKind": "Started",
    "dbCopy.colSize": "Size",
    "dbCopy.colResult": "Result",
    "dbCopy.kindDaily": "Daily",
    "dbCopy.kindHand": "By hand",
    "dbCopy.state.running": "Running",
    "dbCopy.state.succeeded": "Good",
    "dbCopy.state.failed": "Failed",
    "dbCopy.error.canceled":
      "Teldrive was stopped during the copy. Start it again with “Copy now”, or wait for the next daily copy.",
    "dbCopy.error.interrupted":
      "Teldrive ended before the copy was finished. Start it again with “Copy now”, or wait for the next daily copy.",
    "dbCopy.error.too_slow":
      "The other machine did not finish in time. Check its load and the network, then try again.",
    "dbCopy.error.host_key_changed":
      "The other machine shows another host key, so nothing was sent. Open the database copy page and read the warning before you accept a new key.",
    "dbCopy.error.host_key_unknown":
      "The other machine is not trusted yet. Test the connection and compare its fingerprint.",
    "dbCopy.error.login_refused":
      "The other machine does not accept the key of Teldrive. Add the key to ~/.ssh/authorized_keys of this user, and check the user name.",
    "dbCopy.error.unreachable":
      "The other machine does not answer. Check that it is on, that SSH runs there, and that host and port are right.",
    "dbCopy.error.disk_full":
      "The disk of the other machine is full. Make room there, then try again.",
    "dbCopy.error.connection_lost":
      "The connection to the other machine broke off. Check the network, then try again.",
    "dbCopy.error.folder_unusable":
      "The folder on the other machine cannot be used. Check that it exists, that its disk is mounted, and that this user may write there.",
    "dbCopy.error.copy_damaged":
      "The copy came back damaged from the other machine, so it was not kept. Try again. If it happens again, check the disk there.",
    "dbCopy.error.schema_differs":
      "The database does not have the form that this version of Teldrive knows. Start only one version of Teldrive with it, and look in the log of the server.",
    "dbCopy.error.not_configured":
      "Something is missing. Fill in the other machine and the password of the copies, then save.",
    "dbCopy.error.failed":
      "The copy failed for a reason that Teldrive does not know. Read the detail and the log of the server, then try again.",
    "dbCopy.error.database_copy_running":
      "A copy, a download or a test is already running. Wait until it has ended.",
    "dbCopy.error.database_copy_not_tested":
      "These settings have not been tested. Test the connection first.",
    "dbCopy.error.database_copy_invalid":
      "Some values cannot be used. Check host, user and folder.",
    "problems.source.copy": "Database copy",
    "problems.open.databaseCopy": "Open database copy",
    "problems.event.copy_failed": "The last copy of the database failed.",
    "problems.event.copy_overdue":
      "There has been no good copy of the database for more than 48 hours.",
    "problems.next.copy_overdue":
      "Open the page of the copy. Its table names the failures. If the table has no new line, no Teldrive server with background workers is running.",
    "problems.event.workers_held":
      "This database was restored from a copy, and the background workers are still off.",
    "problems.next.workers_held":
      "Check your files. Then run “teldrive resume-workers” on the server and start Teldrive again.",
    "problems.event.copyNotStarted": "The daily copy of the database could not be started.",
    "problems.event.copyOldKept":
      "Older copies of the database could not be removed from the other machine.",
    "problems.next.copyOldKept":
      "The next copy tries again. If the counter grows, check there that the user may delete files in the folder.",
    "problems.event.copyDownload": "The download of a copy of the database broke off.",
  },
  es: {
    "settings.item.databaseCopy": "Copia de la base de datos",
    "dbCopy.title": "Copia de la base de datos",
    "dbCopy.desc":
      "Teldrive puede enviar cada día una copia cifrada de su base de datos a otra máquina. Sin la base de datos, nadie puede volver a componer los archivos de Telegram.",
    "dbCopy.ownerOnly": "Solo para el propietario de esta instalación",
    "dbCopy.ownerOnlyDesc":
      "Una copia contiene los datos de todos los usuarios y las claves del servidor. Los administradores tampoco pueden usar esta página.",
    "dbCopy.loading": "Cargando la copia de la base de datos",
    "dbCopy.loadFailed": "No se pudo cargar la copia de la base de datos",
    "dbCopy.hold": "Los procesos en segundo plano están desactivados",
    "dbCopy.holdText":
      "Esta base de datos se restauró el {restored} a partir de una copia del {copied}. No se hacen copias diarias hasta que los procesos vuelvan a funcionar. Revisa primero tus archivos, luego ejecuta este comando en el servidor e inicia Teldrive de nuevo:",
    "dbCopy.keyChanged": "La otra máquina muestra otra clave de host",
    "dbCopy.keyChangedText":
      "Teldrive no envía ninguna copia allí. O la máquina se instaló de nuevo, o alguien está entre las dos máquinas y se hace pasar por ella. Acepta la clave nueva solo si sabes por qué cambió.",
    "dbCopy.keyTrusted": "Clave de host de confianza",
    "dbCopy.keyShown": "Mostrada ahora",
    "dbCopy.keyAccept": "Aceptar una clave de host nueva",
    "dbCopy.keyAcceptMsg":
      "Teldrive olvida la clave de confianza y la copia diaria se desactiva. Después prueba la conexión y te muestra la clave nueva para que la compares antes de confiar en ella.",
    "dbCopy.keyAcceptConfirm": "Olvidar y probar",
    "dbCopy.daily": "Copia diaria",
    "dbCopy.dailyOff": "Desactivada. No se envía nada hasta que la actives.",
    "dbCopy.dailyOn": "Activada, cada día a las {time}.",
    "dbCopy.needTarget": "Primero rellena «Otra máquina» y guarda.",
    "dbCopy.needPassword": "Primero define la contraseña de las copias y guarda.",
    "dbCopy.needTest": "Primero prueba la conexión y confía en la máquina.",
    "dbCopy.lastGood": "Última copia correcta: {date}",
    "dbCopy.noGood": "Aún no hay ninguna copia correcta.",
    "dbCopy.turnedOn": "La copia diaria está activada",
    "dbCopy.turnedOff": "La copia diaria está desactivada",
    "dbCopy.machine": "Otra máquina",
    "dbCopy.machineDesc":
      "Un ordenador o NAS con SSH que no sea este servidor. Teldrive entra con su propia clave, nunca con una contraseña.",
    "dbCopy.host": "Host",
    "dbCopy.hostHint": "Nombre o dirección, sin sftp://",
    "dbCopy.port": "Puerto",
    "dbCopy.portBad": "Un número del 1 al 65535.",
    "dbCopy.user": "Usuario",
    "dbCopy.folder": "Carpeta",
    "dbCopy.folderHint": "Debe existir ya, por ejemplo /srv/teldrive-copies",
    "dbCopy.publicKey": "Clave de Teldrive",
    "dbCopy.publicKeyHint":
      "Añade esta línea a ~/.ssh/authorized_keys de este usuario en la otra máquina.",
    "dbCopy.copyKey": "Copiar la clave",
    "dbCopy.keyCopied": "Clave copiada",
    "dbCopy.keyCopyFailed": "No se pudo copiar la clave",
    "dbCopy.targetWarn":
      "Con otra máquina, usuario o carpeta, la copia diaria se desactiva. Prueba la conexión y vuelve a activarla.",
    "dbCopy.password": "Contraseña de las copias",
    "dbCopy.passwordWarn":
      "Nadie puede abrir una copia sin esta contraseña, ni siquiera Teldrive. Anótala y guárdala fuera de este servidor.",
    "dbCopy.passwordIsSet":
      "Hay una contraseña definida. Deja ambos campos vacíos para conservarla. Las copias anteriores mantienen la contraseña con la que se hicieron.",
    "dbCopy.passwordNone": "Aún no hay ninguna contraseña.",
    "dbCopy.passwordNew": "Contraseña nueva",
    "dbCopy.passwordRepeat": "Repite la contraseña",
    "dbCopy.passwordShort": "Al menos 12 caracteres.",
    "dbCopy.passwordDiffers": "Las dos contraseñas no coinciden.",
    "dbCopy.schedule": "Horario",
    "dbCopy.time": "Hora del día",
    "dbCopy.timeBad": "Elige una hora.",
    "dbCopy.timeHint": "Tu hora local ({zone}). Se desplaza una hora con el cambio de horario.",
    "dbCopy.kept": "Copias conservadas",
    "dbCopy.keptDesc":
      "Las {count} más recientes. Teldrive solo elimina sus propias copias antiguas.",
    "dbCopy.save": "Guardar",
    "dbCopy.saved": "Ajustes guardados",
    "dbCopy.saveFailed": "No se pudieron guardar los ajustes",
    "dbCopy.unsaved": "Guarda primeiro los cambios.",
    "dbCopy.connection": "Conexión",
    "dbCopy.connectionDesc":
      "La prueba entra, escribe un archivo pequeño, lo vuelve a leer y lo elimina.",
    "dbCopy.test": "Probar la conexión",
    "dbCopy.testGood": "La conexión funciona.",
    "dbCopy.testFree": "Espacio libre allí: {size}.",
    "dbCopy.tested": "Última prueba correcta: {date}",
    "dbCopy.neverTested": "Estos ajustes aún no se han probado.",
    "dbCopy.testFailed": "La prueba falló",
    "dbCopy.compare": "Compara esta huella antes de confiar en la máquina",
    "dbCopy.compareText":
      "La conexión funciona, pero Teldrive aún no conoce esta máquina. Ejecuta este comando en la propia máquina. Una línea debe mostrar la misma huella. Si ninguna coincide, no confíes en ella: ha respondido otra máquina.",
    "dbCopy.fingerprint": "Huella",
    "dbCopy.command": "Comando",
    "dbCopy.trust": "Es la misma, confiar en esta máquina",
    "dbCopy.nowTrusted": "Esta máquina ya es de confianza. Puedes activar la copia diaria.",
    "dbCopy.copies": "Copias",
    "dbCopy.copiesDesc":
      "Una copia solo cuenta como correcta cuando Teldrive la ha vuelto a leer de la otra máquina y la ha comprobado.",
    "dbCopy.copyNow": "Copiar ahora",
    "dbCopy.copyNowDesc": "Envía una copia a la otra máquina de inmediato.",
    "dbCopy.started": "La copia ha comenzado",
    "dbCopy.startFailed": "No se pudo iniciar la copia",
    "dbCopy.downloadFailed": "No se pudo descargar la copia",
    "errors.workersHeld":
      "Esta base de datos se restauró a partir de una copia. Teldrive no borra nada en Telegram hasta que hayas revisado tus archivos y ejecutado «teldrive resume-workers» en el servidor.",
    "dbCopy.download": "Descargar una copia",
    "dbCopy.downloadDesc":
      "Una copia nueva para este dispositivo, cifrada con la misma contraseña. Si la descarga se interrumpe, el archivo no sirve.",
    "dbCopy.running": "Se está haciendo una copia",
    "dbCopy.preparing": "Leyendo la base de datos",
    "dbCopy.sending": "Enviado: {size}",
    "dbCopy.checking": "Comprobando lo que llegó: {size} de {total}",
    "dbCopy.none": "Aún no se ha hecho ninguna copia.",
    "dbCopy.colTime": "Fecha",
    "dbCopy.colKind": "Inicio",
    "dbCopy.colSize": "Tamaño",
    "dbCopy.colResult": "Resultado",
    "dbCopy.kindDaily": "Diaria",
    "dbCopy.kindHand": "A mano",
    "dbCopy.state.running": "En curso",
    "dbCopy.state.succeeded": "Correcta",
    "dbCopy.state.failed": "Fallida",
    "dbCopy.error.canceled":
      "Teldrive se detuvo durante la copia. Iníciala de nuevo con «Copiar ahora» o espera a la próxima copia diaria.",
    "dbCopy.error.interrupted":
      "Teldrive terminó antes de acabar la copia. Iníciala de nuevo con «Copiar ahora» o espera a la próxima copia diaria.",
    "dbCopy.error.too_slow":
      "La otra máquina no terminó a tiempo. Comprueba su carga y la red, y vuelve a intentarlo.",
    "dbCopy.error.host_key_changed":
      "La otra máquina muestra otra clave de host, así que no se envió nada. Abre la página de la copia de la base de datos y lee el aviso antes de aceptar una clave nueva.",
    "dbCopy.error.host_key_unknown":
      "Aún no se confía en la otra máquina. Prueba la conexión y compara su huella.",
    "dbCopy.error.login_refused":
      "La otra máquina no acepta la clave de Teldrive. Añade la clave a ~/.ssh/authorized_keys de este usuario y comprueba el nombre de usuario.",
    "dbCopy.error.unreachable":
      "La otra máquina no responde. Comprueba que esté encendida, que SSH funcione allí y que el host y el puerto sean correctos.",
    "dbCopy.error.disk_full":
      "El disco de la otra máquina está lleno. Libera espacio allí y vuelve a intentarlo.",
    "dbCopy.error.connection_lost":
      "Se cortó la conexión con la otra máquina. Comprueba la red y vuelve a intentarlo.",
    "dbCopy.error.folder_unusable":
      "No se puede usar la carpeta de la otra máquina. Comprueba que exista, que su disco esté montado y que este usuario pueda escribir en ella.",
    "dbCopy.error.copy_damaged":
      "La copia volvió dañada de la otra máquina, así que no se conservó. Vuelve a intentarlo. Si se repite, comprueba el disco de allí.",
    "dbCopy.error.schema_differs":
      "La base de datos no tiene la forma que conoce esta versión de Teldrive. Usa con ella una sola versión de Teldrive y mira el registro del servidor.",
    "dbCopy.error.not_configured":
      "Falta algo. Rellena la otra máquina y la contraseña de las copias, y guarda.",
    "dbCopy.error.failed":
      "La copia falló por un motivo que Teldrive no conoce. Lee el detalle y el registro del servidor, y vuelve a intentarlo.",
    "dbCopy.error.database_copy_running":
      "Ya hay una copia, una descarga o una prueba en curso. Espera a que termine.",
    "dbCopy.error.database_copy_not_tested":
      "Estos ajustes no se han probado. Prueba primero la conexión.",
    "dbCopy.error.database_copy_invalid":
      "Algunos valores no se pueden usar. Comprueba el host, el usuario y la carpeta.",
    "problems.source.copy": "Copia de la base de datos",
    "problems.open.databaseCopy": "Abrir la copia de la base",
    "problems.event.copy_failed": "La última copia de la base de datos falló.",
    "problems.event.copy_overdue":
      "No hay ninguna copia correcta de la base de datos desde hace más de 48 horas.",
    "problems.next.copy_overdue":
      "Abre la página de la copia. Su tabla nombra los fallos. Si la tabla no tiene ninguna línea nueva, no hay en marcha ningún servidor Teldrive con procesos en segundo plano.",
    "problems.event.workers_held":
      "Esta base de datos se restauró a partir de una copia y los procesos en segundo plano siguen desactivados.",
    "problems.next.workers_held":
      "Revisa tus archivos. Luego ejecuta «teldrive resume-workers» en el servidor e inicia Teldrive de nuevo.",
    "problems.event.copyNotStarted": "No se pudo iniciar la copia diaria de la base de datos.",
    "problems.event.copyOldKept":
      "No se pudieron eliminar copias antiguas de la base de datos de la otra máquina.",
    "problems.next.copyOldKept":
      "La próxima copia lo intenta de nuevo. Si el contador aumenta, comprueba allí que el usuario pueda borrar archivos en la carpeta.",
    "problems.event.copyDownload": "Se interrumpió la descarga de una copia de la base de datos.",
  },
  "pt-BR": {
    "settings.item.databaseCopy": "Cópia do banco de dados",
    "dbCopy.title": "Cópia do banco de dados",
    "dbCopy.desc":
      "O Teldrive pode enviar todo dia uma cópia criptografada do seu banco de dados para outra máquina. Sem o banco de dados, ninguém consegue remontar os arquivos do Telegram.",
    "dbCopy.ownerOnly": "Somente para o proprietário desta instalação",
    "dbCopy.ownerOnlyDesc":
      "Uma cópia contém os dados de todos os usuários e as chaves do servidor. Os administradores também não podem usar esta página.",
    "dbCopy.loading": "Carregando a cópia do banco de dados",
    "dbCopy.loadFailed": "Não foi possível carregar a cópia do banco de dados",
    "dbCopy.hold": "Os processos em segundo plano estão desligados",
    "dbCopy.holdText":
      "Este banco de dados foi restaurado em {restored} a partir de uma cópia de {copied}. Nenhuma cópia diária é feita até que os processos voltem a funcionar. Confira primeiro seus arquivos, depois execute este comando no servidor e inicie o Teldrive de novo:",
    "dbCopy.keyChanged": "A outra máquina mostra outra chave de host",
    "dbCopy.keyChangedText":
      "O Teldrive não envia nenhuma cópia para lá. Ou a máquina foi reinstalada, ou alguém está entre as duas máquinas e se passa por ela. Aceite a nova chave somente se souber por que ela mudou.",
    "dbCopy.keyTrusted": "Chave de host confiável",
    "dbCopy.keyShown": "Mostrada agora",
    "dbCopy.keyAccept": "Aceitar uma nova chave de host",
    "dbCopy.keyAcceptMsg":
      "O Teldrive esquece a chave confiável e a cópia diária é desligada. Depois ele testa a conexão e mostra a nova chave, para você comparar antes de confiar nela.",
    "dbCopy.keyAcceptConfirm": "Esquecer e testar",
    "dbCopy.daily": "Cópia diária",
    "dbCopy.dailyOff": "Desligada. Nada é enviado até você ligar.",
    "dbCopy.dailyOn": "Ligada, todo dia às {time}.",
    "dbCopy.needTarget": "Primeiro preencha “Outra máquina” e salve.",
    "dbCopy.needPassword": "Primeiro defina a senha das cópias e salve.",
    "dbCopy.needTest": "Primeiro teste a conexão e confie na máquina.",
    "dbCopy.lastGood": "Última cópia boa: {date}",
    "dbCopy.noGood": "Ainda não há nenhuma cópia boa.",
    "dbCopy.turnedOn": "A cópia diária está ligada",
    "dbCopy.turnedOff": "A cópia diária está desligada",
    "dbCopy.machine": "Outra máquina",
    "dbCopy.machineDesc":
      "Um computador ou NAS com SSH, que não seja este servidor. O Teldrive entra com a própria chave, nunca com uma senha.",
    "dbCopy.host": "Host",
    "dbCopy.hostHint": "Nome ou endereço, sem sftp://",
    "dbCopy.port": "Porta",
    "dbCopy.portBad": "Um número de 1 a 65535.",
    "dbCopy.user": "Usuário",
    "dbCopy.folder": "Pasta",
    "dbCopy.folderHint": "Ela já precisa existir, por exemplo /srv/teldrive-copies",
    "dbCopy.publicKey": "Chave do Teldrive",
    "dbCopy.publicKeyHint":
      "Adicione esta linha a ~/.ssh/authorized_keys deste usuário na outra máquina.",
    "dbCopy.copyKey": "Copiar a chave",
    "dbCopy.keyCopied": "Chave copiada",
    "dbCopy.keyCopyFailed": "Não foi possível copiar a chave",
    "dbCopy.targetWarn":
      "Com outra máquina, usuário ou pasta, a cópia diária é desligada. Teste a conexão e ligue-a de novo.",
    "dbCopy.password": "Senha das cópias",
    "dbCopy.passwordWarn":
      "Ninguém consegue abrir uma cópia sem esta senha, nem mesmo o Teldrive. Anote-a e guarde-a fora deste servidor.",
    "dbCopy.passwordIsSet":
      "Há uma senha definida. Deixe os dois campos vazios para mantê-la. As cópias antigas continuam com a senha com que foram feitas.",
    "dbCopy.passwordNone": "Ainda não há nenhuma senha.",
    "dbCopy.passwordNew": "Nova senha",
    "dbCopy.passwordRepeat": "Repita a senha",
    "dbCopy.passwordShort": "Pelo menos 12 caracteres.",
    "dbCopy.passwordDiffers": "As duas senhas não são iguais.",
    "dbCopy.schedule": "Agendamento",
    "dbCopy.time": "Horário",
    "dbCopy.timeBad": "Escolha um horário.",
    "dbCopy.timeHint":
      "Seu horário local ({zone}). Muda em uma hora quando o horário de verão começa ou termina.",
    "dbCopy.kept": "Cópias mantidas",
    "dbCopy.keptDesc":
      "As {count} mais recentes. O Teldrive remove somente as próprias cópias antigas.",
    "dbCopy.save": "Salvar",
    "dbCopy.saved": "Configurações salvas",
    "dbCopy.saveFailed": "Não foi possível salvar as configurações",
    "dbCopy.unsaved": "Salve primeiro as alterações.",
    "dbCopy.connection": "Conexão",
    "dbCopy.connectionDesc": "O teste entra, grava um pequeno arquivo, lê de volta e o remove.",
    "dbCopy.test": "Testar a conexão",
    "dbCopy.testGood": "A conexão funciona.",
    "dbCopy.testFree": "Espaço livre lá: {size}.",
    "dbCopy.tested": "Último teste bom: {date}",
    "dbCopy.neverTested": "Estas configurações ainda não foram testadas.",
    "dbCopy.testFailed": "O teste falhou",
    "dbCopy.compare": "Compare esta impressão digital antes de confiar na máquina",
    "dbCopy.compareText":
      "A conexão funciona, mas o Teldrive ainda não conhece esta máquina. Execute este comando na própria máquina. Uma linha deve mostrar a mesma impressão digital. Se nenhuma mostrar, não confie: outra máquina respondeu.",
    "dbCopy.fingerprint": "Impressão digital",
    "dbCopy.command": "Comando",
    "dbCopy.trust": "É a mesma, confiar nesta máquina",
    "dbCopy.nowTrusted": "Esta máquina agora é confiável. Você pode ligar a cópia diária.",
    "dbCopy.copies": "Cópias",
    "dbCopy.copiesDesc":
      "Uma cópia só conta como boa depois que o Teldrive a leu de volta da outra máquina e a conferiu.",
    "dbCopy.copyNow": "Copiar agora",
    "dbCopy.copyNowDesc": "Envia uma cópia para a outra máquina na hora.",
    "dbCopy.started": "A cópia começou",
    "dbCopy.startFailed": "Não foi possível iniciar a cópia",
    "dbCopy.downloadFailed": "Não foi possível baixar a cópia",
    "errors.workersHeld":
      "Este banco de dados foi restaurado a partir de uma cópia. O Teldrive não apaga nada no Telegram até que você confira seus arquivos e execute “teldrive resume-workers” no servidor.",
    "dbCopy.download": "Baixar uma cópia",
    "dbCopy.downloadDesc":
      "Uma cópia nova para este dispositivo, criptografada com a mesma senha. Se o download for interrompido, o arquivo não serve.",
    "dbCopy.running": "Uma cópia está sendo feita",
    "dbCopy.preparing": "Lendo o banco de dados",
    "dbCopy.sending": "Enviado: {size}",
    "dbCopy.checking": "Conferindo o que chegou: {size} de {total}",
    "dbCopy.none": "Nenhuma cópia foi feita ainda.",
    "dbCopy.colTime": "Data",
    "dbCopy.colKind": "Início",
    "dbCopy.colSize": "Tamanho",
    "dbCopy.colResult": "Resultado",
    "dbCopy.kindDaily": "Diária",
    "dbCopy.kindHand": "Manual",
    "dbCopy.state.running": "Em andamento",
    "dbCopy.state.succeeded": "Boa",
    "dbCopy.state.failed": "Falhou",
    "dbCopy.error.canceled":
      "O Teldrive foi parado durante a cópia. Inicie de novo com “Copiar agora” ou espere a próxima cópia diária.",
    "dbCopy.error.interrupted":
      "O Teldrive terminou antes de concluir a cópia. Inicie de novo com “Copiar agora” ou espere a próxima cópia diária.",
    "dbCopy.error.too_slow":
      "A outra máquina não terminou a tempo. Verifique a carga dela e a rede e tente de novo.",
    "dbCopy.error.host_key_changed":
      "A outra máquina mostra outra chave de host, por isso nada foi enviado. Abra a página da cópia do banco de dados e leia o aviso antes de aceitar uma nova chave.",
    "dbCopy.error.host_key_unknown":
      "A outra máquina ainda não é confiável. Teste a conexão e compare a impressão digital dela.",
    "dbCopy.error.login_refused":
      "A outra máquina não aceita a chave do Teldrive. Adicione a chave a ~/.ssh/authorized_keys deste usuário e confira o nome de usuário.",
    "dbCopy.error.unreachable":
      "A outra máquina não responde. Verifique se ela está ligada, se o SSH funciona nela e se o host e a porta estão certos.",
    "dbCopy.error.disk_full":
      "O disco da outra máquina está cheio. Libere espaço nela e tente de novo.",
    "dbCopy.error.connection_lost":
      "A conexão com a outra máquina caiu. Verifique a rede e tente de novo.",
    "dbCopy.error.folder_unusable":
      "A pasta na outra máquina não pode ser usada. Verifique se ela existe, se o disco dela está montado e se este usuário pode gravar nela.",
    "dbCopy.error.copy_damaged":
      "A cópia voltou danificada da outra máquina, por isso não foi mantida. Tente de novo. Se acontecer outra vez, verifique o disco dela.",
    "dbCopy.error.schema_differs":
      "O banco de dados não tem a forma que esta versão do Teldrive conhece. Use apenas uma versão do Teldrive com ele e veja o log do servidor.",
    "dbCopy.error.not_configured":
      "Falta alguma coisa. Preencha a outra máquina e a senha das cópias e salve.",
    "dbCopy.error.failed":
      "A cópia falhou por um motivo que o Teldrive não conhece. Leia o detalhe e o log do servidor e tente de novo.",
    "dbCopy.error.database_copy_running":
      "Já há uma cópia, um download ou um teste em andamento. Espere terminar.",
    "dbCopy.error.database_copy_not_tested":
      "Estas configurações não foram testadas. Teste primeiro a conexão.",
    "dbCopy.error.database_copy_invalid":
      "Alguns valores não podem ser usados. Verifique o host, o usuário e a pasta.",
    "problems.source.copy": "Cópia do banco de dados",
    "problems.open.databaseCopy": "Abrir a cópia do banco",
    "problems.event.copy_failed": "A última cópia do banco de dados falhou.",
    "problems.event.copy_overdue":
      "Não há nenhuma cópia boa do banco de dados há mais de 48 horas.",
    "problems.next.copy_overdue":
      "Abra a página da cópia. A tabela mostra as falhas. Se a tabela não tiver nenhuma linha nova, não há nenhum servidor Teldrive com processos em segundo plano em execução.",
    "problems.event.workers_held":
      "Este banco de dados foi restaurado de uma cópia e os processos em segundo plano ainda estão desligados.",
    "problems.next.workers_held":
      "Confira seus arquivos. Depois execute “teldrive resume-workers” no servidor e inicie o Teldrive de novo.",
    "problems.event.copyNotStarted": "Não foi possível iniciar a cópia diária do banco de dados.",
    "problems.event.copyOldKept":
      "Não foi possível remover cópias antigas do banco de dados da outra máquina.",
    "problems.next.copyOldKept":
      "A próxima cópia tenta de novo. Se o contador crescer, verifique lá se o usuário pode apagar arquivos na pasta.",
    "problems.event.copyDownload": "O download de uma cópia do banco de dados foi interrompido.",
  },
  ru: {
    "settings.item.databaseCopy": "Копия базы",
    "dbCopy.title": "Копия базы",
    "dbCopy.desc":
      "Teldrive может каждый день отправлять зашифрованную копию своей базы данных на другую машину. Без базы никто не соберёт файлы из Telegram заново.",
    "dbCopy.ownerOnly": "Только для владельца этой установки",
    "dbCopy.ownerOnlyDesc":
      "В копии лежат данные всех пользователей и ключи сервера. Администраторам эта страница тоже недоступна.",
    "dbCopy.loading": "Загрузка сведений о копии базы",
    "dbCopy.loadFailed": "Не удалось загрузить сведения о копии базы",
    "dbCopy.hold": "Фоновые задачи выключены",
    "dbCopy.holdText":
      "Эта база восстановлена {restored} из копии от {copied}. Пока фоновые задачи выключены, ежедневные копии не делаются. Сначала проверьте файлы, затем выполните на сервере эту команду и запустите Teldrive заново:",
    "dbCopy.keyChanged": "Другая машина показывает другой ключ хоста",
    "dbCopy.keyChangedText":
      "Teldrive не отправляет туда копии. Либо машину установили заново, либо кто-то стоит между двумя машинами и выдаёт себя за неё. Принимайте новый ключ, только если знаете, почему он изменился.",
    "dbCopy.keyTrusted": "Доверенный ключ хоста",
    "dbCopy.keyShown": "Показан сейчас",
    "dbCopy.keyAccept": "Принять новый ключ хоста",
    "dbCopy.keyAcceptMsg":
      "Teldrive забудет доверенный ключ, и ежедневная копия выключится. Затем он проверит соединение и покажет новый ключ, чтобы вы сравнили его, прежде чем доверять.",
    "dbCopy.keyAcceptConfirm": "Забыть и проверить",
    "dbCopy.daily": "Ежедневная копия",
    "dbCopy.dailyOff": "Выключена. Ничего не отправляется, пока вы её не включите.",
    "dbCopy.dailyOn": "Включена, каждый день в {time}.",
    "dbCopy.needTarget": "Сначала заполните «Другую машину» и сохраните.",
    "dbCopy.needPassword": "Сначала задайте пароль копий и сохраните.",
    "dbCopy.needTest": "Сначала проверьте соединение и подтвердите доверие к машине.",
    "dbCopy.lastGood": "Последняя хорошая копия: {date}",
    "dbCopy.noGood": "Хорошей копии ещё нет.",
    "dbCopy.turnedOn": "Ежедневная копия включена",
    "dbCopy.turnedOff": "Ежедневная копия выключена",
    "dbCopy.machine": "Другая машина",
    "dbCopy.machineDesc":
      "Компьютер или NAS с SSH, но не этот сервер. Teldrive входит по своему ключу, а не по паролю.",
    "dbCopy.host": "Адрес",
    "dbCopy.hostHint": "Имя или адрес, без sftp://",
    "dbCopy.port": "Порт",
    "dbCopy.portBad": "Число от 1 до 65535.",
    "dbCopy.user": "Пользователь",
    "dbCopy.folder": "Папка",
    "dbCopy.folderHint": "Она должна уже существовать, например /srv/teldrive-copies",
    "dbCopy.publicKey": "Ключ Teldrive",
    "dbCopy.publicKeyHint":
      "Добавьте эту строку в ~/.ssh/authorized_keys этого пользователя на другой машине.",
    "dbCopy.copyKey": "Скопировать ключ",
    "dbCopy.keyCopied": "Ключ скопирован",
    "dbCopy.keyCopyFailed": "Не удалось скопировать ключ",
    "dbCopy.targetWarn":
      "При смене машины, пользователя или папки ежедневная копия выключится. Проверьте соединение и включите её снова.",
    "dbCopy.password": "Пароль копий",
    "dbCopy.passwordWarn":
      "Без этого пароля никто не откроет копию, даже Teldrive. Запишите его и храните вне этого сервера.",
    "dbCopy.passwordIsSet":
      "Пароль задан. Чтобы оставить его, не заполняйте оба поля. Старые копии открываются паролем, с которым они сделаны.",
    "dbCopy.passwordNone": "Пароль ещё не задан.",
    "dbCopy.passwordNew": "Новый пароль",
    "dbCopy.passwordRepeat": "Повторите пароль",
    "dbCopy.passwordShort": "Не меньше 12 символов.",
    "dbCopy.passwordDiffers": "Пароли не совпадают.",
    "dbCopy.schedule": "Расписание",
    "dbCopy.time": "Время суток",
    "dbCopy.timeBad": "Выберите время.",
    "dbCopy.timeHint": "Ваше местное время ({zone}). При переводе часов сдвигается на час.",
    "dbCopy.kept": "Сколько копий хранится",
    "dbCopy.keptDesc": "Последние {count}. Teldrive удаляет только свои более старые копии.",
    "dbCopy.save": "Сохранить",
    "dbCopy.saved": "Настройки сохранены",
    "dbCopy.saveFailed": "Не удалось сохранить настройки",
    "dbCopy.unsaved": "Сначала сохраните изменения.",
    "dbCopy.connection": "Соединение",
    "dbCopy.connectionDesc":
      "Проверка входит на машину, записывает маленький файл, читает его и удаляет.",
    "dbCopy.test": "Проверить соединение",
    "dbCopy.testGood": "Соединение работает.",
    "dbCopy.testFree": "Свободно там: {size}.",
    "dbCopy.tested": "Последняя успешная проверка: {date}",
    "dbCopy.neverTested": "Эти настройки ещё не проверены.",
    "dbCopy.testFailed": "Проверка не удалась",
    "dbCopy.compare": "Сравните этот отпечаток, прежде чем доверять машине",
    "dbCopy.compareText":
      "Соединение работает, но Teldrive ещё не знает эту машину. Выполните эту команду на самой другой машине. В одной из строк должен быть такой же отпечаток. Если его нет, не доверяйте: ответила другая машина.",
    "dbCopy.fingerprint": "Отпечаток",
    "dbCopy.command": "Команда",
    "dbCopy.trust": "Он совпадает, доверять этой машине",
    "dbCopy.nowTrusted": "Теперь этой машине можно доверять. Включите ежедневную копию.",
    "dbCopy.copies": "Копии",
    "dbCopy.copiesDesc":
      "Копия считается хорошей, только когда Teldrive прочитал её с другой машины и проверил.",
    "dbCopy.copyNow": "Сделать копию сейчас",
    "dbCopy.copyNowDesc": "Сразу отправляет копию на другую машину.",
    "dbCopy.started": "Копирование началось",
    "dbCopy.startFailed": "Не удалось начать копирование",
    "dbCopy.downloadFailed": "Не удалось скачать копию",
    "errors.workersHeld":
      "Эта база восстановлена из копии. Teldrive ничего не удаляет в Telegram, пока вы не проверите файлы и не выполните на сервере «teldrive resume-workers».",
    "dbCopy.download": "Скачать копию",
    "dbCopy.downloadDesc":
      "Свежая копия для этого устройства, зашифрованная тем же паролем. Если скачивание прервётся, файл непригоден.",
    "dbCopy.running": "Делается копия",
    "dbCopy.preparing": "Чтение базы данных",
    "dbCopy.sending": "Отправлено: {size}",
    "dbCopy.checking": "Проверка полученного: {size} из {total}",
    "dbCopy.none": "Копий ещё не было.",
    "dbCopy.colTime": "Время",
    "dbCopy.colKind": "Запуск",
    "dbCopy.colSize": "Размер",
    "dbCopy.colResult": "Результат",
    "dbCopy.kindDaily": "По расписанию",
    "dbCopy.kindHand": "Вручную",
    "dbCopy.state.running": "Идёт",
    "dbCopy.state.succeeded": "Хорошая",
    "dbCopy.state.failed": "Не удалась",
    "dbCopy.error.canceled":
      "Teldrive остановили во время копирования. Нажмите «Сделать копию сейчас» или дождитесь следующей ежедневной копии.",
    "dbCopy.error.interrupted":
      "Teldrive завершился раньше, чем копия была готова. Нажмите «Сделать копию сейчас» или дождитесь следующей ежедневной копии.",
    "dbCopy.error.too_slow":
      "Другая машина не успела закончить вовремя. Проверьте её нагрузку и сеть и повторите.",
    "dbCopy.error.host_key_changed":
      "Другая машина показывает другой ключ хоста, поэтому ничего не отправлено. Откройте страницу «Копия базы» и прочитайте предупреждение, прежде чем принимать новый ключ.",
    "dbCopy.error.host_key_unknown":
      "Доверие к другой машине ещё не подтверждено. Проверьте соединение и сравните отпечаток.",
    "dbCopy.error.login_refused":
      "Другая машина не принимает ключ Teldrive. Добавьте ключ в ~/.ssh/authorized_keys этого пользователя и проверьте имя пользователя.",
    "dbCopy.error.unreachable":
      "Другая машина не отвечает. Проверьте, что она включена, что на ней работает SSH и что адрес и порт верны.",
    "dbCopy.error.disk_full": "Диск другой машины заполнен. Освободите там место и повторите.",
    "dbCopy.error.connection_lost":
      "Соединение с другой машиной прервалось. Проверьте сеть и повторите.",
    "dbCopy.error.folder_unusable":
      "Папку на другой машине нельзя использовать. Проверьте, что она существует, что её диск подключён и что этот пользователь может в неё писать.",
    "dbCopy.error.copy_damaged":
      "Копия вернулась с другой машины повреждённой и не сохранена. Повторите. Если это повторится, проверьте диск той машины.",
    "dbCopy.error.schema_differs":
      "База данных устроена не так, как ожидает эта версия Teldrive. Запускайте с ней только одну версию Teldrive и посмотрите журнал сервера.",
    "dbCopy.error.not_configured":
      "Чего-то не хватает. Заполните другую машину и пароль копий и сохраните.",
    "dbCopy.error.failed":
      "Причина сбоя Teldrive неизвестна. Прочитайте подробность и журнал сервера и повторите.",
    "dbCopy.error.database_copy_running":
      "Уже идёт копирование, скачивание или проверка. Дождитесь окончания.",
    "dbCopy.error.database_copy_not_tested":
      "Эти настройки не проверены. Сначала проверьте соединение.",
    "dbCopy.error.database_copy_invalid":
      "Некоторые значения не подходят. Проверьте адрес, пользователя и папку.",
    "problems.source.copy": "Копия базы",
    "problems.open.databaseCopy": "Открыть копию базы",
    "problems.event.copy_failed": "Последняя копия базы не удалась.",
    "problems.event.copy_overdue": "Уже больше 48 часов нет хорошей копии базы.",
    "problems.next.copy_overdue":
      "Откройте страницу копии. В её таблице названы сбои. Если новых строк нет, значит не работает ни один сервер Teldrive с фоновыми задачами.",
    "problems.event.workers_held":
      "Эта база восстановлена из копии, и фоновые задачи всё ещё выключены.",
    "problems.next.workers_held":
      "Проверьте файлы. Затем выполните на сервере «teldrive resume-workers» и запустите Teldrive заново.",
    "problems.event.copyNotStarted": "Не удалось начать ежедневную копию базы.",
    "problems.event.copyOldKept": "Не удалось удалить старые копии базы с другой машины.",
    "problems.next.copyOldKept":
      "Следующая копия попробует снова. Если счётчик растёт, проверьте там, может ли пользователь удалять файлы в папке.",
    "problems.event.copyDownload": "Скачивание копии базы прервалось.",
  },
  fr: {
    "settings.item.databaseCopy": "Copie de la base",
    "dbCopy.title": "Copie de la base de données",
    "dbCopy.desc":
      "Teldrive peut envoyer chaque jour une copie chiffrée de sa base de données vers une autre machine. Sans la base, personne ne peut reconstituer les fichiers de Telegram.",
    "dbCopy.ownerOnly": "Réservé au propriétaire de cette installation",
    "dbCopy.ownerOnlyDesc":
      "Une copie contient les données de tous les utilisateurs et les clés du serveur. Les administrateurs n’ont pas non plus accès à cette page.",
    "dbCopy.loading": "Chargement de la copie de la base",
    "dbCopy.loadFailed": "La copie de la base n’a pas pu être chargée",
    "dbCopy.hold": "Les tâches de fond sont arrêtées",
    "dbCopy.holdText":
      "Cette base a été restaurée le {restored} à partir d’une copie du {copied}. Aucune copie quotidienne n’est faite tant que ces tâches sont arrêtées. Vérifiez d’abord vos fichiers, puis exécutez cette commande sur le serveur et redémarrez Teldrive :",
    "dbCopy.keyChanged": "L’autre machine présente une autre clé d’hôte",
    "dbCopy.keyChangedText":
      "Teldrive n’y envoie aucune copie. Soit la machine a été réinstallée, soit quelqu’un s’est placé entre les deux machines et se fait passer pour elle. N’acceptez la nouvelle clé que si vous savez pourquoi elle a changé.",
    "dbCopy.keyTrusted": "Clé d’hôte de confiance",
    "dbCopy.keyShown": "Présentée maintenant",
    "dbCopy.keyAccept": "Accepter une nouvelle clé d’hôte",
    "dbCopy.keyAcceptMsg":
      "Teldrive oublie la clé de confiance et la copie quotidienne s’arrête. Il teste ensuite la connexion et affiche la nouvelle clé, pour que vous la compariez avant de lui faire confiance.",
    "dbCopy.keyAcceptConfirm": "Oublier et tester",
    "dbCopy.daily": "Copie quotidienne",
    "dbCopy.dailyOff": "Désactivée. Rien n’est envoyé tant que vous ne l’activez pas.",
    "dbCopy.dailyOn": "Activée, chaque jour à {time}.",
    "dbCopy.needTarget": "Remplissez d’abord « Autre machine » et enregistrez.",
    "dbCopy.needPassword": "Définissez d’abord le mot de passe des copies et enregistrez.",
    "dbCopy.needTest": "Testez d’abord la connexion et faites confiance à la machine.",
    "dbCopy.lastGood": "Dernière bonne copie : {date}",
    "dbCopy.noGood": "Il n’y a pas encore de bonne copie.",
    "dbCopy.turnedOn": "La copie quotidienne est activée",
    "dbCopy.turnedOff": "La copie quotidienne est désactivée",
    "dbCopy.machine": "Autre machine",
    "dbCopy.machineDesc":
      "Un ordinateur ou NAS avec SSH, autre que ce serveur. Teldrive se connecte avec sa propre clé, jamais avec un mot de passe.",
    "dbCopy.host": "Hôte",
    "dbCopy.hostHint": "Nom ou adresse, sans sftp://",
    "dbCopy.port": "Port",
    "dbCopy.portBad": "Un nombre de 1 à 65535.",
    "dbCopy.user": "Utilisateur",
    "dbCopy.folder": "Dossier",
    "dbCopy.folderHint": "Il doit déjà exister, par exemple /srv/teldrive-copies",
    "dbCopy.publicKey": "Clé de Teldrive",
    "dbCopy.publicKeyHint":
      "Ajoutez cette ligne à ~/.ssh/authorized_keys de cet utilisateur sur l’autre machine.",
    "dbCopy.copyKey": "Copier la clé",
    "dbCopy.keyCopied": "Clé copiée",
    "dbCopy.keyCopyFailed": "La clé n’a pas pu être copiée",
    "dbCopy.targetWarn":
      "Avec une autre machine, un autre utilisateur ou un autre dossier, la copie quotidienne s’arrête. Testez la connexion et réactivez-la.",
    "dbCopy.password": "Mot de passe des copies",
    "dbCopy.passwordWarn":
      "Personne ne peut ouvrir une copie sans ce mot de passe, pas même Teldrive. Notez-le et gardez-le hors de ce serveur.",
    "dbCopy.passwordIsSet":
      "Un mot de passe est défini. Laissez les deux champs vides pour le garder. Les anciennes copies gardent le mot de passe avec lequel elles ont été faites.",
    "dbCopy.passwordNone": "Aucun mot de passe n’est encore défini.",
    "dbCopy.passwordNew": "Nouveau mot de passe",
    "dbCopy.passwordRepeat": "Répétez le mot de passe",
    "dbCopy.passwordShort": "Au moins 12 caractères.",
    "dbCopy.passwordDiffers": "Les deux mots de passe ne sont pas identiques.",
    "dbCopy.schedule": "Planification",
    "dbCopy.time": "Heure",
    "dbCopy.timeBad": "Choisissez une heure.",
    "dbCopy.timeHint":
      "Votre heure locale ({zone}). Elle se décale d’une heure au changement d’heure.",
    "dbCopy.kept": "Copies conservées",
    "dbCopy.keptDesc":
      "Les {count} plus récentes. Teldrive ne supprime que ses propres copies plus anciennes.",
    "dbCopy.save": "Enregistrer",
    "dbCopy.saved": "Réglages enregistrés",
    "dbCopy.saveFailed": "Les réglages n’ont pas pu être enregistrés",
    "dbCopy.unsaved": "Enregistrez d’abord vos modifications.",
    "dbCopy.connection": "Connexion",
    "dbCopy.connectionDesc":
      "Le test se connecte, écrit un petit fichier, le relit et le supprime.",
    "dbCopy.test": "Tester la connexion",
    "dbCopy.testGood": "La connexion fonctionne.",
    "dbCopy.testFree": "Espace libre là-bas : {size}.",
    "dbCopy.tested": "Dernier test réussi : {date}",
    "dbCopy.neverTested": "Ces réglages n’ont pas encore été testés.",
    "dbCopy.testFailed": "Le test a échoué",
    "dbCopy.compare": "Comparez cette empreinte avant de faire confiance à la machine",
    "dbCopy.compareText":
      "La connexion fonctionne, mais Teldrive ne connaît pas encore cette machine. Exécutez cette commande sur l’autre machine elle-même. Une ligne doit afficher la même empreinte. Sinon, ne lui faites pas confiance : une autre machine a répondu.",
    "dbCopy.fingerprint": "Empreinte",
    "dbCopy.command": "Commande",
    "dbCopy.trust": "Elle est identique, faire confiance à cette machine",
    "dbCopy.nowTrusted":
      "Cette machine est maintenant de confiance. Vous pouvez activer la copie quotidienne.",
    "dbCopy.copies": "Copies",
    "dbCopy.copiesDesc":
      "Une copie ne compte comme bonne qu’après avoir été relue sur l’autre machine et vérifiée par Teldrive.",
    "dbCopy.copyNow": "Copier maintenant",
    "dbCopy.copyNowDesc": "Envoie tout de suite une copie vers l’autre machine.",
    "dbCopy.started": "La copie a commencé",
    "dbCopy.startFailed": "La copie n’a pas pu démarrer",
    "dbCopy.downloadFailed": "La copie n’a pas pu être téléchargée",
    "errors.workersHeld":
      "Cette base a été restaurée à partir d’une copie. Teldrive ne supprime rien dans Telegram tant que vous n’avez pas vérifié vos fichiers et exécuté « teldrive resume-workers » sur le serveur.",
    "dbCopy.download": "Télécharger une copie",
    "dbCopy.downloadDesc":
      "Une copie fraîche pour cet appareil, chiffrée avec le même mot de passe. Si le téléchargement s’interrompt, le fichier est inutilisable.",
    "dbCopy.running": "Une copie est en cours",
    "dbCopy.preparing": "Lecture de la base de données",
    "dbCopy.sending": "Envoyé : {size}",
    "dbCopy.checking": "Vérification de ce qui est arrivé : {size} sur {total}",
    "dbCopy.none": "Aucune copie n’a encore été faite.",
    "dbCopy.colTime": "Date",
    "dbCopy.colKind": "Lancement",
    "dbCopy.colSize": "Taille",
    "dbCopy.colResult": "Résultat",
    "dbCopy.kindDaily": "Quotidien",
    "dbCopy.kindHand": "Manuel",
    "dbCopy.state.running": "En cours",
    "dbCopy.state.succeeded": "Bonne",
    "dbCopy.state.failed": "Échouée",
    "dbCopy.error.canceled":
      "Teldrive a été arrêté pendant la copie. Relancez-la avec « Copier maintenant » ou attendez la prochaine copie quotidienne.",
    "dbCopy.error.interrupted":
      "Teldrive s’est arrêté avant la fin de la copie. Relancez-la avec « Copier maintenant » ou attendez la prochaine copie quotidienne.",
    "dbCopy.error.too_slow":
      "L’autre machine n’a pas terminé à temps. Vérifiez sa charge et le réseau, puis réessayez.",
    "dbCopy.error.host_key_changed":
      "L’autre machine présente une autre clé d’hôte, donc rien n’a été envoyé. Ouvrez la page de la copie de la base et lisez l’avertissement avant d’accepter une nouvelle clé.",
    "dbCopy.error.host_key_unknown":
      "L’autre machine n’est pas encore de confiance. Testez la connexion et comparez son empreinte.",
    "dbCopy.error.login_refused":
      "L’autre machine n’accepte pas la clé de Teldrive. Ajoutez la clé à ~/.ssh/authorized_keys de cet utilisateur et vérifiez le nom d’utilisateur.",
    "dbCopy.error.unreachable":
      "L’autre machine ne répond pas. Vérifiez qu’elle est allumée, que SSH y fonctionne et que l’hôte et le port sont corrects.",
    "dbCopy.error.disk_full":
      "Le disque de l’autre machine est plein. Libérez-y de la place, puis réessayez.",
    "dbCopy.error.connection_lost":
      "La connexion avec l’autre machine s’est interrompue. Vérifiez le réseau, puis réessayez.",
    "dbCopy.error.folder_unusable":
      "Le dossier sur l’autre machine est inutilisable. Vérifiez qu’il existe, que son disque est monté et que cet utilisateur peut y écrire.",
    "dbCopy.error.copy_damaged":
      "La copie est revenue endommagée de l’autre machine et n’a donc pas été gardée. Réessayez. Si cela se reproduit, vérifiez son disque.",
    "dbCopy.error.schema_differs":
      "La base de données n’a pas la forme que connaît cette version de Teldrive. N’utilisez qu’une seule version de Teldrive avec elle et regardez le journal du serveur.",
    "dbCopy.error.not_configured":
      "Il manque quelque chose. Remplissez l’autre machine et le mot de passe des copies, puis enregistrez.",
    "dbCopy.error.failed":
      "L’échec a une cause que Teldrive ne connaît pas. Lisez le détail et le journal du serveur, puis réessayez.",
    "dbCopy.error.database_copy_running":
      "Une copie, un téléchargement ou un test est déjà en cours. Attendez qu’il soit terminé.",
    "dbCopy.error.database_copy_not_tested":
      "Ces réglages n’ont pas été testés. Testez d’abord la connexion.",
    "dbCopy.error.database_copy_invalid":
      "Certaines valeurs ne conviennent pas. Vérifiez l’hôte, l’utilisateur et le dossier.",
    "problems.source.copy": "Copie de la base",
    "problems.open.databaseCopy": "Ouvrir la copie de la base",
    "problems.event.copy_failed": "La dernière copie de la base de données a échoué.",
    "problems.event.copy_overdue":
      "Il n’y a pas eu de bonne copie de la base de données depuis plus de 48 heures.",
    "problems.next.copy_overdue":
      "Ouvrez la page de la copie. Son tableau nomme les échecs. S’il n’a aucune nouvelle ligne, aucun serveur Teldrive avec tâches de fond ne fonctionne.",
    "problems.event.workers_held":
      "Cette base a été restaurée à partir d’une copie, et les tâches de fond sont encore arrêtées.",
    "problems.next.workers_held":
      "Vérifiez vos fichiers. Exécutez ensuite « teldrive resume-workers » sur le serveur et redémarrez Teldrive.",
    "problems.event.copyNotStarted":
      "La copie quotidienne de la base de données n’a pas pu démarrer.",
    "problems.event.copyOldKept":
      "D’anciennes copies de la base n’ont pas pu être supprimées de l’autre machine.",
    "problems.next.copyOldKept":
      "La prochaine copie réessaie. Si le compteur augmente, vérifiez là-bas que l’utilisateur peut supprimer des fichiers dans le dossier.",
    "problems.event.copyDownload": "Le téléchargement d’une copie de la base s’est interrompu.",
  },
  de: {
    "settings.item.databaseCopy": "Datenbankkopie",
    "dbCopy.title": "Kopie der Datenbank",
    "dbCopy.desc":
      "Teldrive kann jeden Tag eine verschlüsselte Kopie seiner Datenbank an einen anderen Rechner schicken. Ohne die Datenbank kann niemand die Dateien aus Telegram wieder zusammensetzen.",
    "dbCopy.ownerOnly": "Nur für den Besitzer dieser Installation",
    "dbCopy.ownerOnlyDesc":
      "Eine Kopie enthält die Daten aller Benutzer und die Schlüssel des Servers. Auch Administratoren können diese Seite nicht benutzen.",
    "dbCopy.loading": "Kopie der Datenbank wird geladen",
    "dbCopy.loadFailed": "Die Kopie der Datenbank konnte nicht geladen werden",
    "dbCopy.hold": "Die Hintergrundaufgaben sind aus",
    "dbCopy.holdText":
      "Diese Datenbank wurde am {restored} aus einer Kopie vom {copied} wiederhergestellt. Bis die Aufgaben wieder laufen, entstehen keine täglichen Kopien. Prüfe zuerst deine Dateien, führe dann auf dem Server diesen Befehl aus und starte Teldrive neu:",
    "dbCopy.keyChanged": "Der andere Rechner zeigt einen anderen Hostschlüssel",
    "dbCopy.keyChangedText":
      "Teldrive schickt keine Kopie dorthin. Entweder wurde der Rechner neu eingerichtet, oder jemand sitzt zwischen den beiden Rechnern und gibt sich für ihn aus. Nimm den neuen Schlüssel nur an, wenn du weißt, warum er sich geändert hat.",
    "dbCopy.keyTrusted": "Vertrauter Hostschlüssel",
    "dbCopy.keyShown": "Jetzt gezeigt",
    "dbCopy.keyAccept": "Neuen Hostschlüssel annehmen",
    "dbCopy.keyAcceptMsg":
      "Teldrive vergisst den vertrauten Schlüssel, und die tägliche Kopie geht aus. Dann testet es die Verbindung und zeigt dir den neuen Schlüssel, damit du ihn vergleichst, bevor du ihm vertraust.",
    "dbCopy.keyAcceptConfirm": "Vergessen und testen",
    "dbCopy.daily": "Tägliche Kopie",
    "dbCopy.dailyOff": "Aus. Es wird nichts gesendet, bis du sie einschaltest.",
    "dbCopy.dailyOn": "An, jeden Tag um {time}.",
    "dbCopy.needTarget": "Fülle zuerst „Anderer Rechner“ aus und speichere.",
    "dbCopy.needPassword": "Lege zuerst das Passwort der Kopien fest und speichere.",
    "dbCopy.needTest": "Teste zuerst die Verbindung und vertraue dem Rechner.",
    "dbCopy.lastGood": "Letzte gute Kopie: {date}",
    "dbCopy.noGood": "Es gibt noch keine gute Kopie.",
    "dbCopy.turnedOn": "Die tägliche Kopie ist an",
    "dbCopy.turnedOff": "Die tägliche Kopie ist aus",
    "dbCopy.machine": "Anderer Rechner",
    "dbCopy.machineDesc":
      "Ein Computer oder NAS mit SSH, nicht dieser Server. Teldrive meldet sich mit seinem eigenen Schlüssel an, nie mit einem Passwort.",
    "dbCopy.host": "Adresse",
    "dbCopy.hostHint": "Name oder Adresse, ohne sftp://",
    "dbCopy.port": "Port",
    "dbCopy.portBad": "Eine Zahl von 1 bis 65535.",
    "dbCopy.user": "Benutzer",
    "dbCopy.folder": "Ordner",
    "dbCopy.folderHint": "Er muss schon da sein, zum Beispiel /srv/teldrive-copies",
    "dbCopy.publicKey": "Schlüssel von Teldrive",
    "dbCopy.publicKeyHint":
      "Füge diese Zeile auf dem anderen Rechner in ~/.ssh/authorized_keys dieses Benutzers ein.",
    "dbCopy.copyKey": "Schlüssel kopieren",
    "dbCopy.keyCopied": "Schlüssel kopiert",
    "dbCopy.keyCopyFailed": "Der Schlüssel konnte nicht kopiert werden",
    "dbCopy.targetWarn":
      "Mit einem anderen Rechner, Benutzer oder Ordner geht die tägliche Kopie aus. Teste die Verbindung und schalte sie wieder ein.",
    "dbCopy.password": "Passwort der Kopien",
    "dbCopy.passwordWarn":
      "Ohne dieses Passwort kann niemand eine Kopie öffnen, auch Teldrive nicht. Schreib es auf und bewahre es außerhalb dieses Servers auf.",
    "dbCopy.passwordIsSet":
      "Ein Passwort ist festgelegt. Lass beide Felder leer, um es zu behalten. Ältere Kopien behalten das Passwort, mit dem sie gemacht wurden.",
    "dbCopy.passwordNone": "Es ist noch kein Passwort festgelegt.",
    "dbCopy.passwordNew": "Neues Passwort",
    "dbCopy.passwordRepeat": "Passwort wiederholen",
    "dbCopy.passwordShort": "Mindestens 12 Zeichen.",
    "dbCopy.passwordDiffers": "Die beiden Passwörter sind nicht gleich.",
    "dbCopy.schedule": "Zeitplan",
    "dbCopy.time": "Uhrzeit",
    "dbCopy.timeBad": "Wähle eine Uhrzeit.",
    "dbCopy.timeHint":
      "Deine Ortszeit ({zone}). Bei der Zeitumstellung verschiebt sie sich um eine Stunde.",
    "dbCopy.kept": "Aufbewahrte Kopien",
    "dbCopy.keptDesc": "Die neuesten {count}. Teldrive löscht nur seine eigenen älteren Kopien.",
    "dbCopy.save": "Speichern",
    "dbCopy.saved": "Einstellungen gespeichert",
    "dbCopy.saveFailed": "Die Einstellungen konnten nicht gespeichert werden",
    "dbCopy.unsaved": "Speichere zuerst deine Änderungen.",
    "dbCopy.connection": "Verbindung",
    "dbCopy.connectionDesc":
      "Der Test meldet sich an, schreibt eine kleine Datei, liest sie zurück und löscht sie.",
    "dbCopy.test": "Verbindung testen",
    "dbCopy.testGood": "Die Verbindung funktioniert.",
    "dbCopy.testFree": "Freier Platz dort: {size}.",
    "dbCopy.tested": "Letzter guter Test: {date}",
    "dbCopy.neverTested": "Diese Einstellungen sind noch nicht getestet.",
    "dbCopy.testFailed": "Der Test ist fehlgeschlagen",
    "dbCopy.compare": "Vergleiche diesen Fingerabdruck, bevor du dem Rechner vertraust",
    "dbCopy.compareText":
      "Die Verbindung funktioniert, aber Teldrive kennt diesen Rechner noch nicht. Führe diesen Befehl auf dem anderen Rechner selbst aus. Eine Zeile muss denselben Fingerabdruck zeigen. Wenn nicht, vertraue ihm nicht: Dann hat ein anderer Rechner geantwortet.",
    "dbCopy.fingerprint": "Fingerabdruck",
    "dbCopy.command": "Befehl",
    "dbCopy.trust": "Er ist gleich, diesem Rechner vertrauen",
    "dbCopy.nowTrusted":
      "Diesem Rechner wird jetzt vertraut. Du kannst die tägliche Kopie einschalten.",
    "dbCopy.copies": "Kopien",
    "dbCopy.copiesDesc":
      "Eine Kopie gilt erst als gut, wenn Teldrive sie vom anderen Rechner zurückgelesen und geprüft hat.",
    "dbCopy.copyNow": "Jetzt kopieren",
    "dbCopy.copyNowDesc": "Schickt sofort eine Kopie an den anderen Rechner.",
    "dbCopy.started": "Die Kopie hat begonnen",
    "dbCopy.startFailed": "Die Kopie konnte nicht gestartet werden",
    "dbCopy.downloadFailed": "Die Kopie konnte nicht heruntergeladen werden",
    "errors.workersHeld":
      "Diese Datenbank wurde aus einer Kopie wiederhergestellt. Teldrive löscht nichts in Telegram, bis du deine Dateien geprüft und auf dem Server „teldrive resume-workers“ ausgeführt hast.",
    "dbCopy.download": "Kopie herunterladen",
    "dbCopy.downloadDesc":
      "Eine frische Kopie für dieses Gerät, mit demselben Passwort verschlüsselt. Bricht der Download ab, ist die Datei unbrauchbar.",
    "dbCopy.running": "Eine Kopie wird gemacht",
    "dbCopy.preparing": "Datenbank wird gelesen",
    "dbCopy.sending": "Gesendet: {size}",
    "dbCopy.checking": "Prüfung des Angekommenen: {size} von {total}",
    "dbCopy.none": "Es wurde noch keine Kopie gemacht.",
    "dbCopy.colTime": "Zeit",
    "dbCopy.colKind": "Start",
    "dbCopy.colSize": "Größe",
    "dbCopy.colResult": "Ergebnis",
    "dbCopy.kindDaily": "Täglich",
    "dbCopy.kindHand": "Von Hand",
    "dbCopy.state.running": "Läuft",
    "dbCopy.state.succeeded": "Gut",
    "dbCopy.state.failed": "Fehlgeschlagen",
    "dbCopy.error.canceled":
      "Teldrive wurde während der Kopie beendet. Starte sie mit „Jetzt kopieren“ neu oder warte auf die nächste tägliche Kopie.",
    "dbCopy.error.interrupted":
      "Teldrive endete, bevor die Kopie fertig war. Starte sie mit „Jetzt kopieren“ neu oder warte auf die nächste tägliche Kopie.",
    "dbCopy.error.too_slow":
      "Der andere Rechner wurde nicht rechtzeitig fertig. Prüfe seine Auslastung und das Netz und versuch es noch einmal.",
    "dbCopy.error.host_key_changed":
      "Der andere Rechner zeigt einen anderen Hostschlüssel, deshalb wurde nichts gesendet. Öffne die Seite der Datenbankkopie und lies die Warnung, bevor du einen neuen Schlüssel annimmst.",
    "dbCopy.error.host_key_unknown":
      "Dem anderen Rechner wird noch nicht vertraut. Teste die Verbindung und vergleiche seinen Fingerabdruck.",
    "dbCopy.error.login_refused":
      "Der andere Rechner nimmt den Schlüssel von Teldrive nicht an. Füge den Schlüssel in ~/.ssh/authorized_keys dieses Benutzers ein und prüfe den Benutzernamen.",
    "dbCopy.error.unreachable":
      "Der andere Rechner antwortet nicht. Prüfe, ob er an ist, ob dort SSH läuft und ob Adresse und Port stimmen.",
    "dbCopy.error.disk_full":
      "Die Festplatte des anderen Rechners ist voll. Mach dort Platz und versuch es noch einmal.",
    "dbCopy.error.connection_lost":
      "Die Verbindung zum anderen Rechner ist abgebrochen. Prüfe das Netz und versuch es noch einmal.",
    "dbCopy.error.folder_unusable":
      "Der Ordner auf dem anderen Rechner ist nicht benutzbar. Prüfe, ob es ihn gibt, ob seine Festplatte eingehängt ist und ob dieser Benutzer dort schreiben darf.",
    "dbCopy.error.copy_damaged":
      "Die Kopie kam beschädigt vom anderen Rechner zurück und wurde nicht behalten. Versuch es noch einmal. Wenn es wieder passiert, prüfe dort die Festplatte.",
    "dbCopy.error.schema_differs":
      "Die Datenbank hat nicht die Form, die diese Version von Teldrive kennt. Starte nur eine Version von Teldrive mit ihr und sieh im Protokoll des Servers nach.",
    "dbCopy.error.not_configured":
      "Es fehlt etwas. Fülle den anderen Rechner und das Passwort der Kopien aus und speichere.",
    "dbCopy.error.failed":
      "Es ist aus einem Grund fehlgeschlagen, den Teldrive nicht kennt. Lies die Einzelheit und das Protokoll des Servers und versuch es noch einmal.",
    "dbCopy.error.database_copy_running":
      "Es läuft schon eine Kopie, ein Download oder ein Test. Warte, bis er zu Ende ist.",
    "dbCopy.error.database_copy_not_tested":
      "Diese Einstellungen sind nicht getestet. Teste zuerst die Verbindung.",
    "dbCopy.error.database_copy_invalid":
      "Manche Werte sind nicht benutzbar. Prüfe Adresse, Benutzer und Ordner.",
    "problems.source.copy": "Datenbankkopie",
    "problems.open.databaseCopy": "Datenbankkopie öffnen",
    "problems.event.copy_failed": "Die letzte Kopie der Datenbank ist fehlgeschlagen.",
    "problems.event.copy_overdue":
      "Seit mehr als 48 Stunden gibt es keine gute Kopie der Datenbank.",
    "problems.next.copy_overdue":
      "Öffne die Seite der Kopie. Ihre Tabelle nennt die Fehler. Hat sie keine neue Zeile, läuft kein Teldrive-Server mit Hintergrundaufgaben.",
    "problems.event.workers_held":
      "Diese Datenbank wurde aus einer Kopie wiederhergestellt, und die Hintergrundaufgaben sind noch aus.",
    "problems.next.workers_held":
      "Prüfe deine Dateien. Führe dann auf dem Server „teldrive resume-workers“ aus und starte Teldrive neu.",
    "problems.event.copyNotStarted":
      "Die tägliche Kopie der Datenbank konnte nicht gestartet werden.",
    "problems.event.copyOldKept":
      "Ältere Kopien der Datenbank konnten auf dem anderen Rechner nicht gelöscht werden.",
    "problems.next.copyOldKept":
      "Die nächste Kopie versucht es wieder. Wenn der Zähler steigt, prüfe dort, ob der Benutzer im Ordner Dateien löschen darf.",
    "problems.event.copyDownload": "Der Download einer Kopie der Datenbank ist abgebrochen.",
  },
  "zh-CN": {
    "settings.item.databaseCopy": "数据库副本",
    "dbCopy.title": "数据库副本",
    "dbCopy.desc":
      "Teldrive 可以每天将数据库的加密副本发送到另一台机器。没有数据库，任何人都无法重新拼合 Telegram 中的文件。",
    "dbCopy.ownerOnly": "仅限此安装的所有者",
    "dbCopy.ownerOnlyDesc": "副本包含所有用户的数据和服务器密钥。管理员也不能使用此页面。",
    "dbCopy.loading": "正在加载数据库副本",
    "dbCopy.loadFailed": "无法加载数据库副本",
    "dbCopy.hold": "后台任务已关闭",
    "dbCopy.holdText":
      "此数据库于 {restored} 从 {copied} 的副本恢复。后台任务重新运行之前不会制作每日副本。请先检查文件，然后在服务器上运行此命令并重新启动 Teldrive：",
    "dbCopy.keyChanged": "另一台机器显示了不同的主机密钥",
    "dbCopy.keyChangedText":
      "Teldrive 不会向那里发送副本。要么是该机器被重新安装，要么是有人在两台机器之间冒充它。只有在知道密钥为何改变时才接受新密钥。",
    "dbCopy.keyTrusted": "受信任的主机密钥",
    "dbCopy.keyShown": "当前显示",
    "dbCopy.keyAccept": "接受新的主机密钥",
    "dbCopy.keyAcceptMsg":
      "Teldrive 会忘记受信任的密钥，并关闭每日副本。随后它会测试连接并显示新密钥，供您在信任之前进行比较。",
    "dbCopy.keyAcceptConfirm": "忘记并测试",
    "dbCopy.daily": "每日副本",
    "dbCopy.dailyOff": "已关闭。在您开启之前不会发送任何内容。",
    "dbCopy.dailyOn": "已开启，每天 {time}。",
    "dbCopy.needTarget": "请先填写“另一台机器”并保存。",
    "dbCopy.needPassword": "请先设置副本密码并保存。",
    "dbCopy.needTest": "请先测试连接并信任该机器。",
    "dbCopy.lastGood": "上次成功的副本：{date}",
    "dbCopy.noGood": "尚无成功的副本。",
    "dbCopy.turnedOn": "每日副本已开启",
    "dbCopy.turnedOff": "每日副本已关闭",
    "dbCopy.machine": "另一台机器",
    "dbCopy.machineDesc":
      "带有 SSH 的计算机或 NAS，不能是此服务器。Teldrive 使用自己的密钥登录，从不使用密码。",
    "dbCopy.host": "主机",
    "dbCopy.hostHint": "名称或地址，不含 sftp://",
    "dbCopy.port": "端口",
    "dbCopy.portBad": "1 到 65535 之间的数字。",
    "dbCopy.user": "用户",
    "dbCopy.folder": "文件夹",
    "dbCopy.folderHint": "必须已存在，例如 /srv/teldrive-copies",
    "dbCopy.publicKey": "Teldrive 的密钥",
    "dbCopy.publicKeyHint": "请将此行添加到另一台机器上该用户的 ~/.ssh/authorized_keys。",
    "dbCopy.copyKey": "复制密钥",
    "dbCopy.keyCopied": "密钥已复制",
    "dbCopy.keyCopyFailed": "无法复制密钥",
    "dbCopy.targetWarn": "更改机器、用户或文件夹后，每日副本会关闭。请测试连接并重新开启。",
    "dbCopy.password": "副本密码",
    "dbCopy.passwordWarn":
      "没有此密码，任何人都无法打开副本，Teldrive 也不行。请记下密码并保存在此服务器之外。",
    "dbCopy.passwordIsSet": "密码已设置。两个字段留空即可保留。旧副本仍使用制作时的密码。",
    "dbCopy.passwordNone": "尚未设置密码。",
    "dbCopy.passwordNew": "新密码",
    "dbCopy.passwordRepeat": "重复密码",
    "dbCopy.passwordShort": "至少 12 个字符。",
    "dbCopy.passwordDiffers": "两次输入的密码不一致。",
    "dbCopy.schedule": "计划",
    "dbCopy.time": "时间",
    "dbCopy.timeBad": "请选择时间。",
    "dbCopy.timeHint": "您的本地时间（{zone}）。夏令时切换时会偏移一小时。",
    "dbCopy.kept": "保留的副本",
    "dbCopy.keptDesc": "最新的 {count} 份。Teldrive 只删除自己的旧副本。",
    "dbCopy.save": "保存",
    "dbCopy.saved": "设置已保存",
    "dbCopy.saveFailed": "无法保存设置",
    "dbCopy.unsaved": "请先保存更改。",
    "dbCopy.connection": "连接",
    "dbCopy.connectionDesc": "测试会登录、写入一个小文件、读回并将其删除。",
    "dbCopy.test": "测试连接",
    "dbCopy.testGood": "连接正常。",
    "dbCopy.testFree": "那里的可用空间：{size}。",
    "dbCopy.tested": "上次成功测试：{date}",
    "dbCopy.neverTested": "这些设置尚未测试。",
    "dbCopy.testFailed": "测试失败",
    "dbCopy.compare": "信任该机器之前，请比较此指纹",
    "dbCopy.compareText":
      "连接正常，但 Teldrive 还不认识这台机器。请在另一台机器本机上运行此命令。其中一行必须显示相同的指纹。如果没有，请不要信任：应答的是另一台机器。",
    "dbCopy.fingerprint": "指纹",
    "dbCopy.command": "命令",
    "dbCopy.trust": "指纹相同，信任这台机器",
    "dbCopy.nowTrusted": "现在已信任这台机器。您可以开启每日副本。",
    "dbCopy.copies": "副本",
    "dbCopy.copiesDesc": "只有在 Teldrive 从另一台机器读回并检查之后，副本才算成功。",
    "dbCopy.copyNow": "立即复制",
    "dbCopy.copyNowDesc": "立即向另一台机器发送副本。",
    "dbCopy.started": "已开始制作副本",
    "dbCopy.startFailed": "无法开始制作副本",
    "dbCopy.downloadFailed": "无法下载副本",
    "errors.workersHeld":
      "此数据库是从副本恢复的。在您检查文件并在服务器上运行“teldrive resume-workers”之前，Teldrive 不会删除 Telegram 中的任何内容。",
    "dbCopy.download": "下载副本",
    "dbCopy.downloadDesc": "为此设备生成的新副本，使用相同密码加密。如果下载中断，文件将无法使用。",
    "dbCopy.running": "正在制作副本",
    "dbCopy.preparing": "正在读取数据库",
    "dbCopy.sending": "已发送：{size}",
    "dbCopy.checking": "正在检查已到达的内容：{size} / {total}",
    "dbCopy.none": "尚未制作副本。",
    "dbCopy.colTime": "时间",
    "dbCopy.colKind": "启动方式",
    "dbCopy.colSize": "大小",
    "dbCopy.colResult": "结果",
    "dbCopy.kindDaily": "每日",
    "dbCopy.kindHand": "手动",
    "dbCopy.state.running": "进行中",
    "dbCopy.state.succeeded": "成功",
    "dbCopy.state.failed": "失败",
    "dbCopy.error.canceled":
      "制作副本时 Teldrive 被停止。请点击“立即复制”重新开始，或等待下一次每日副本。",
    "dbCopy.error.interrupted":
      "Teldrive 在副本完成之前结束。请点击“立即复制”重新开始，或等待下一次每日副本。",
    "dbCopy.error.too_slow": "另一台机器未能及时完成。请检查其负载和网络，然后重试。",
    "dbCopy.error.host_key_changed":
      "另一台机器显示了不同的主机密钥，因此未发送任何内容。请打开数据库副本页面，阅读警告后再接受新密钥。",
    "dbCopy.error.host_key_unknown": "尚未信任另一台机器。请测试连接并比较其指纹。",
    "dbCopy.error.login_refused":
      "另一台机器不接受 Teldrive 的密钥。请将密钥添加到该用户的 ~/.ssh/authorized_keys，并检查用户名。",
    "dbCopy.error.unreachable":
      "另一台机器没有响应。请检查它是否开机、SSH 是否运行，以及主机和端口是否正确。",
    "dbCopy.error.disk_full": "另一台机器的磁盘已满。请释放空间后重试。",
    "dbCopy.error.connection_lost": "与另一台机器的连接中断。请检查网络后重试。",
    "dbCopy.error.folder_unusable":
      "无法使用另一台机器上的文件夹。请检查它是否存在、磁盘是否已挂载，以及该用户是否有写入权限。",
    "dbCopy.error.copy_damaged":
      "副本从另一台机器读回时已损坏，因此未保留。请重试。如果再次发生，请检查那里的磁盘。",
    "dbCopy.error.schema_differs":
      "数据库的结构不是此版本 Teldrive 所知的结构。请只用一个版本的 Teldrive 连接它，并查看服务器日志。",
    "dbCopy.error.not_configured": "缺少信息。请填写另一台机器和副本密码，然后保存。",
    "dbCopy.error.failed": "失败原因 Teldrive 未知。请阅读详细信息和服务器日志，然后重试。",
    "dbCopy.error.database_copy_running": "已有副本、下载或测试正在进行。请等待其结束。",
    "dbCopy.error.database_copy_not_tested": "这些设置尚未测试。请先测试连接。",
    "dbCopy.error.database_copy_invalid": "某些值无法使用。请检查主机、用户和文件夹。",
    "problems.source.copy": "数据库副本",
    "problems.open.databaseCopy": "打开数据库副本",
    "problems.event.copy_failed": "上一次数据库副本失败。",
    "problems.event.copy_overdue": "已超过 48 小时没有成功的数据库副本。",
    "problems.next.copy_overdue":
      "请打开副本页面，表中列出了失败原因。如果表中没有新行，则没有带后台任务的 Teldrive 服务器在运行。",
    "problems.event.workers_held": "此数据库是从副本恢复的，后台任务仍处于关闭状态。",
    "problems.next.workers_held":
      "请检查文件，然后在服务器上运行“teldrive resume-workers”并重新启动 Teldrive。",
    "problems.event.copyNotStarted": "无法开始每日数据库副本。",
    "problems.event.copyOldKept": "无法从另一台机器删除旧的数据库副本。",
    "problems.next.copyOldKept":
      "下一次副本会重试。如果计数增加，请检查该用户是否可以删除那里文件夹中的文件。",
    "problems.event.copyDownload": "数据库副本的下载中断。",
  },
};
