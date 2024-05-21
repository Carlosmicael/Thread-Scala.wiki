# Programacion Concurrente en Scala
![image](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/75ca41b6-5a0e-489a-b3a3-9f02d8d20895)

La concurrencia en Scala es una característica poderosa que permite a los desarrolladores escribir programas que pueden realizar múltiples tareas simultáneamente, aprovechando al máximo los recursos disponibles y mejorando el rendimiento de las aplicaciones. Scala ofrece varias herramientas y abstracciones para trabajar con concurrencia de manera efectiva, incluidos hilos, futuros, actores y el modelo de programación funcional.

Los Futuros en Scala (implementados en varias librerias) y el modelo de actores en Akka, permiten modelar e implementar soluciones que aprovechan las características del hardware moderno: Múltiples núcleos de procesamiento, centenares de millas de megas de memoria; redundando en la capacidad de soportar concurrencia aumentando su disponibilidad y comportamiento correcto.

## Futuros en Scala
Un Futuro en Scala es un objeto que contendrá un valor que posiblemente aún no existe pero se espera que se obtenga eventualmente. Los Futuros permiten avanzar en el flujo de instrucciones mientras se obtiene el valor esperado en paralelo.

* **Definición**: Para definir un Futuro, se necesita un ExecutionContext, responsable de ejecutar el cálculo del Futuro en un nuevo hilo o en un pool de hilos. Scala proporciona un ExecutionContext por defecto respaldado por una ForkJoinPool.

* **Uso de Futuros**: Los Futuros se utilizan para manejar asincronía. Se pueden componer y manipular usando funciones como map y flatMap. Los Futuros en Scala pueden estar en tres estados: incompleto, completado con éxito o completado con error.

## Actores en Scala y Akka
Akka es una librería que implementa el modelo de actores en Scala. Este modelo es ventajoso para mantener el estado y protegerlo de la concurrencia, permitiendo soluciones que combinan el modelo de actores con los principios del diseño orientado a objetos (OO).
* **Modelo de Actores**:Los actores pueden mantener estado y protegerlo, similar a los objetos en OO. Interactúan mediante el intercambio de mensajes, protegiendo su encapsulamiento. Esto permite diseñar soluciones simples y potentes que son fáciles de razonar y mantener.

![image](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/8c7454d8-4402-46e4-aa5e-92fc85ce0428)

# Diferencias y Similitudes entre Java y Scala
![image](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/3999ca63-4ee4-4bfd-8d15-7931f9017f03)



![Captura de pantalla 2024-05-21 082040](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/e1acfb9d-e445-4302-9a0b-221691abd74d)
