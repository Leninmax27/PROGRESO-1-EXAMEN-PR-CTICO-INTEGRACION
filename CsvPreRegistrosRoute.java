import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

public class CsvPreRegistrosRoute extends RouteBuilder {

    private static final String[] ENCABEZADO_ESPERADO = {
            "patient_id",
            "full_name",
            "appointment_date",
            "insurance_code"
    };

    private static final Set<String> CODIGOS_SEGURO_VALIDOS =
            Set.of("IESS", "PRIVADO", "NINGUNO");

    private static final Pattern FORMATO_FECHA =
            Pattern.compile("\\d{4}-\\d{2}-\\d{2}");

    @Override
    public void configure() {

        from("file:data/input"
                + "?include=.*\\.csv"
                + "&readLock=changed"
                + "&noop=false"
                + "&move=../archive/${file:name.noext}_${date:now:yyyy-MM-dd_HHmmss}.${file:ext}"
                + "&moveFailed=../error/${file:name.noext}_failed_${date:now:yyyy-MM-dd_HHmmss}.${file:ext}")
            .routeId("procesar-pre-registros-csv")

            .convertBodyTo(String.class)

            .log("Archivo recibido: ${header.CamelFileName}")

            .process(this::validarCsv)

            .choice()
                .when(exchangeProperty("csvValido").isEqualTo(true))
                    .log("Archivo VALIDO: ${header.CamelFileName} - ${exchangeProperty.detalleValidacion}")
                    .toD("file:data/output?fileName=${file:name}")
                .otherwise()
                    .log("Archivo INVALIDO: ${header.CamelFileName} - ${exchangeProperty.detalleValidacion}")
                    .toD("file:data/error?fileName=${file:name}")
            .end()

            .log("Procesamiento finalizado: ${header.CamelFileName}. El archivo original fue archivado con timestamp.");
    }

    private void validarCsv(Exchange exchange) {
        String contenido = exchange.getIn().getBody(String.class);

        List<String> errores = new ArrayList<>();

        if (contenido == null || contenido.trim().isEmpty()) {
            errores.add("El archivo está vacío.");
            marcarResultado(exchange, false, errores);
            return;
        }

        contenido = contenido.replace("\uFEFF", "");
        String[] lineas = contenido.split("\\r?\\n");

        if (lineas.length < 2) {
            errores.add("El archivo no contiene datos, solo encabezado o está incompleto.");
            marcarResultado(exchange, false, errores);
            return;
        }

        String[] encabezado = separarLinea(lineas[0]);

        if (!Arrays.equals(encabezado, ENCABEZADO_ESPERADO)) {
            errores.add("Encabezado incorrecto. Se esperaba: patient_id,full_name,appointment_date,insurance_code");
        }

        for (int i = 1; i < lineas.length; i++) {
            String linea = lineas[i].trim();

            if (linea.isEmpty()) {
                errores.add("Fila " + (i + 1) + ": fila vacía.");
                continue;
            }

            String[] campos = separarLinea(linea);

            if (campos.length != 4) {
                errores.add("Fila " + (i + 1) + ": cantidad de columnas incorrecta.");
                continue;
            }

            String patientId = campos[0];
            String fullName = campos[1];
            String appointmentDate = campos[2];
            String insuranceCode = campos[3];

            if (patientId.isBlank() || fullName.isBlank() || appointmentDate.isBlank() || insuranceCode.isBlank()) {
                errores.add("Fila " + (i + 1) + ": existen campos vacíos.");
            }

            if (!FORMATO_FECHA.matcher(appointmentDate).matches()) {
                errores.add("Fila " + (i + 1) + ": appointment_date no cumple el formato YYYY-MM-DD.");
            } else {
                try {
                    LocalDate.parse(appointmentDate);
                } catch (DateTimeParseException e) {
                    errores.add("Fila " + (i + 1) + ": appointment_date no es una fecha válida.");
                }
            }

            if (!CODIGOS_SEGURO_VALIDOS.contains(insuranceCode.toUpperCase())) {
                errores.add("Fila " + (i + 1) + ": insurance_code no permitido. Valores válidos: IESS, PRIVADO, NINGUNO.");
            }
        }

        marcarResultado(exchange, errores.isEmpty(), errores);
    }

    private String[] separarLinea(String linea) {
        String[] partes = linea.split(",", -1);

        for (int i = 0; i < partes.length; i++) {
            partes[i] = partes[i].trim();
        }

        return partes;
    }

    private void marcarResultado(Exchange exchange, boolean valido, List<String> errores) {
        exchange.setProperty("csvValido", valido);

        if (valido) {
            exchange.setProperty("detalleValidacion", "Encabezado y filas correctas.");
        } else {
            exchange.setProperty("detalleValidacion", String.join(" | ", errores));
        }
    }
}