/*
 * étudiants : GOUTAL Thomas, DESHORMEAUX Vivian
 */

#if defined HAVE_CONFIG_H
#include "config.h"
#endif

#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>

#include "utils.h"
#include "myassert.h"

#include "master_worker.h"


/************************************************************************
 * Données persistantes d'un worker
 ************************************************************************/
typedef struct
{
    //les données, dans le schéma du sujet, «W 40 (3)» correspond à elt = 40 et card = 3
    float elt; //l'élément dont je suis responsable
    int card; // combien de fois il est présent

    //descripteurs de fichier
    int fdIn; // je lis les ordres de mon père ici
    int fdOut; // je réponds à mon père ici
    int fdToMaster; // tube commun vers le master

    //serviront quand le worker aura des fils
    pid_t pidLeft; // -1 = pas de fils gauche
    int fdToLeft, fdFromLeft;
    pid_t pidRight; // -1 = pas de fils droit
    int fdToRight, fdFromRight;
} Data;


/************************************************************************
 * Usage et analyse des arguments passés en ligne de commande
 ************************************************************************/
static void usage(const char *exeName, const char *message)
{
    fprintf(stderr, "usage : %s <elt> <fdIn> <fdOut> <fdToMaster>\n", exeName);
    fprintf(stderr, "   <elt> : élément géré par le worker\n");
    fprintf(stderr, "   <fdIn> : canal d'entrée (en provenance du père)\n");
    fprintf(stderr, "   <fdOut> : canal de sortie (vers le père)\n");
    fprintf(stderr, "   <fdToMaster> : canal de sortie directement vers le master\n");
    if (message != NULL)
        fprintf(stderr, "message : %s\n", message);
    exit(EXIT_FAILURE);
}

static void parseArgs(int argc, char * argv[], Data *data)
{
    myassert(data != NULL, "il faut l'environnement d'exécution");

    if (argc != 5)
        usage(argv[0], "Nombre d'arguments incorrect");

    //exemple avec ./worker 5.5 7 10 6
    data->elt = strtof(argv[1], NULL); //"5.5" -> 5.5, strtof(texte, NULL) convertit un texte en float
    data->card = 1; //je viens d'être inséré une fois, si un worker existe, c'est qu'on a inséré son élément une fois
    data->fdIn = strtol(argv[2], NULL, 10); //"7" -> 7, 10 pour base décimale, conversion texte -> int
    data->fdOut = strtol(argv[3], NULL, 10); //"10" -> 10
    data->fdToMaster = strtol(argv[4], NULL, 10); //"6" -> 6
    data->pidLeft = data->pidRight = -1; //un nouveau worker est une feuille
}

void createLeftSon(Data *data, float elt){
    int ret;
    int toSon[2];
    int fromSon[2];

    //verif que fils gauche n'exite pas deja
    myassert(data->pidLeft == -1, "test existence fils gauche");

    //creation des tubes
    ret = pipe(toSon);
    myassert(ret != -1, "creation tube toWorker");
    ret = pipe(fromSon);
    myassert(ret != -1, "creation tube fromWorker");

    data->pidLeft = fork();
    myassert(data->pidLeft != -1, "duplication worker");

    if(data->pidLeft == 0){ //partie fils
        ret = close(toSon[1]);
        myassert(ret != -1, "close toSon[1]");
        ret = close(fromSon[0]);
        myassert(ret != -1, "close fromSon[0]");

        //transfo param exec -> stirng
        char strToSon[16];
        char strFromSon[16];
        char strToM[16];
        char strElt[32];

        snprintf(strToSon, sizeof(strToSon), "%d", toSon[0]); 
        snprintf(strFromSon, sizeof(strFromSon), "%d", fromSon[1]); 
        snprintf(strToM, sizeof(strToM), "%d", data->fdToMaster); 
        snprintf(strElt, sizeof(strElt), "%a", elt); //cf createFirstWorker master.c

        ret = execl("./worker", "./worker", strElt, strToSon, strFromSon, strToM, NULL);
        myassert(ret != -1, "exec worker left son");
    }
    else{ //partie pere
        ret = close(toSon[0]);
        myassert(ret != -1, "close toSon[0]");
        ret = close(fromSon[1]);
        myassert(ret != -1, "close fromSon[1]");

        data->fdToLeft = toSon[1];
        data->fdFromLeft = fromSon[0];
    }
}

void createRightSon(Data *data, float elt){
    int ret;
    int toSon[2];
    int fromSon[2];

    //verif que fils droit n'exite pas deja
    myassert(data->pidRight == -1, "test existence fils droit");

    //creation des tubes
    ret = pipe(toSon);
    myassert(ret != -1, "creation tube toWorker");
    ret = pipe(fromSon);
    myassert(ret != -1, "creation tube fromWorker");

    data->pidRight = fork();
    myassert(data->pidRight != -1, "duplication worker");

    if(data->pidRight == 0){ //partie fils
        ret = close(toSon[1]);
        myassert(ret != -1, "close toSon[1]");
        ret = close(fromSon[0]);
        myassert(ret != -1, "close fromSon[0]");

        //transfo param exec -> stirng
        char strToSon[16];
        char strFromSon[16];
        char strToM[16];
        char strElt[32];

        snprintf(strToSon, sizeof(strToSon), "%d", toSon[0]); 
        snprintf(strFromSon, sizeof(strFromSon), "%d", fromSon[1]); 
        snprintf(strToM, sizeof(strToM), "%d", data->fdToMaster); 
        snprintf(strElt, sizeof(strElt), "%a", elt); //cf createFirstWorker master.c

        ret = execl("./worker", "./worker", strElt, strToSon, strFromSon, strToM, NULL);
        myassert(ret != -1, "exec worker right son");
    }
    else{ //partie pere
        ret = close(toSon[0]);
        myassert(ret != -1, "close toSon[0]");
        ret = close(fromSon[1]);
        myassert(ret != -1, "close fromSon[1]");

        data->fdToRight = toSon[1];
        data->fdFromRight = fromSon[0];
    }
}



/************************************************************************
 * Stop 
 ************************************************************************/
void stopAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre stop\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, retOrder;
    int sonCpt;
    // - traiter les cas où les fils n'existent pas
    // - envoyer au worker gauche ordre de fin (cf. master_worker.h)
    // - envoyer au worker droit ordre de fin (cf. master_worker.h)
    // - attendre la fin des deux fils

    sonCpt = 0;
    retOrder = MW_ORDER_STOP;

    if(data->pidLeft != -1){
        ret = write(data->fdToLeft, &retOrder, sizeof(int));
        myassert(ret == sizeof(int), "send order stop left son");
        sonCpt++;
    }
    
    if(data->pidRight != -1){
        ret = write(data->fdToRight, &retOrder, sizeof(int));
        myassert(ret == sizeof(int), "send order stop right son");
        sonCpt++;
    }

    for(int i=0; i<sonCpt; i++)
        wait(NULL);
    
    //END TODO
}


/************************************************************************
 * Combien d'éléments
 ************************************************************************/
static void howManyAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre how many\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, orderRet;
    int elems, distinctElems, tmp;

    elems = distinctElems = tmp = 0;
    // - traiter les cas où les fils n'existent pas
    // - pour chaque fils
    //       . envoyer ordre howmany (cf. master_worker.h)
    //       . recevoir accusé de réception (cf. master_worker.h)
    //       . recevoir deux résultats (nb elts, nb elts distincts) venant du fils
    if(data->pidLeft != -1){
        orderRet = MW_ORDER_HOW_MANY;

        ret = write(data->fdToLeft, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order how many to left son");

        ret = read(data->fdFromLeft , &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "read ret order howmany from left son");
        myassert(orderRet == MW_ANSWER_HOW_MANY, "check ret order from left son is correct anwser");

        ret = read(data->fdFromLeft, &tmp, sizeof(int));
        myassert(ret == sizeof(int), "write elems");

        elems += tmp;

        ret = read(data->fdFromLeft, &tmp, sizeof(int));
        myassert(ret == sizeof(int), "write distinctElemes");

        distinctElems += tmp;
    }

    if(data->pidRight != -1){
        orderRet = MW_ORDER_HOW_MANY;

        ret = write(data->fdToRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order how many to right son");

        ret = read(data->fdFromRight , &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "read ret order howmany from right son");
        myassert(orderRet == MW_ANSWER_HOW_MANY, "check ret order from right son is correct anwser");

        ret = read(data->fdFromRight, &tmp, sizeof(int));
        myassert(ret == sizeof(int), "write elems");

        elems += tmp;

        ret = read(data->fdFromRight, &tmp, sizeof(int));
        myassert(ret == sizeof(int), "write distinctElemes");

        distinctElems += tmp;
    }



    // - envoyer l'accusé de réception au père (cf. master_worker.h)
    // - envoyer les résultats (les cumuls des deux quantités + la valeur locale) au père

    elems += data->card;
    distinctElems += 1;
    orderRet = MW_ANSWER_HOW_MANY;

    ret = write(data->fdOut, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write ret how many");
    ret = write(data->fdOut, &elems, sizeof(int));
    myassert(ret == sizeof(int), "write elems");
    ret = write(data->fdOut, &distinctElems, sizeof(int));
    myassert(ret == sizeof(int), "write distinctElemes");
    //END TODO
}


/************************************************************************
 * Minimum
 ************************************************************************/
static void minimumAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre minimum\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, orderRet;
    // - si le fils gauche n'existe pas (on est sur le minimum)
    //       . envoyer l'accusé de réception au master (cf. master_worker.h)
    //       . envoyer l'élément du worker courant au master
    if(data->pidLeft == -1){
        orderRet = MW_ANSWER_MINIMUM;

        ret = write(data->fdToMaster, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write ret minimum");

        ret = write(data->fdToMaster, &data->elt, sizeof(float));
        myassert(ret == sizeof(float), "write minimum");
    }
    // - sinon
    //       . envoyer au worker gauche ordre minimum (cf. master_worker.h)
    //       . note : c'est un des descendants qui enverra le résultat au master
    else{
        orderRet = MW_ORDER_MINIMUM;

        ret = write(data->fdToLeft, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "ret minimum");
    }
    //END TODO
}


/************************************************************************
 * Maximum
 ************************************************************************/
static void maximumAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre maximum\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, orderRet;
    // cf. explications pour le minimum
        if(data->pidRight == -1){
        orderRet = MW_ANSWER_MAXIMUM;

        ret = write(data->fdToMaster, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write ret maximum");

        ret = write(data->fdToMaster, &data->elt, sizeof(float));
        myassert(ret == sizeof(float), "write maximum");
    }
    else{
        orderRet = MW_ORDER_MAXIMUM;

        ret = write(data->fdToRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write maximum");
    }
    //END TODO
}


/************************************************************************
 * Existence
 ************************************************************************/
static void existAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre exist\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, orderRet;
    float elem;
    int occ;

    // - recevoir l'élément à tester en provenance du père
    ret = read(data->fdIn, &elem, sizeof(float));
    myassert(ret == sizeof(float), "read elem exist"); 
    // - si élément courant == élément à tester
    //       . envoyer au master l'accusé de réception de réussite (cf. master_worker.h)
    //       . envoyer cardinalité de l'élément courant au master
    if(elem == data->elt){
        orderRet = MW_ANSWER_EXIST_YES;
        occ = data->card;

        ret = write(data->fdToMaster, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write ret exist");
        ret = write(data->fdToMaster, &occ, sizeof(int));
        myassert(ret == sizeof(int), "write occ exists");
    }
    // - sinon si (elt à tester < elt courant) et (pas de fils gauche)
    //       . envoyer au master l'accusé de réception d'échec (cf. master_worker.h)
    // - sinon si (elt à tester > elt courant) et (pas de fils droit)
    //       . envoyer au master l'accusé de réception d'échec (cf. master_worker.h)
    else if((elem < data->elt && data->pidLeft == -1)||(elem > data->elt && data->pidRight == -1)){
        orderRet = MW_ANSWER_EXIST_NO;

        ret = write(data->fdToMaster, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write ret does not exist");
    }
    // - sinon si (elt à tester < elt courant)
    //       . envoyer au worker gauche ordre exist (cf. master_worker.h)
    //       . envoyer au worker gauche élément à tester
    //       . note : c'est un des descendants qui enverra le résultat au master
    else if(elem < data->elt){
        orderRet = MW_ORDER_EXIST;

        ret = write(data->fdToLeft, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order exist to left son");

        ret = write(data->fdToLeft, &elem, sizeof(float));
        myassert(ret == sizeof(float), "write elem exists to left son");
    }
    // - sinon (donc elt à tester > elt courant)
    //       . envoyer au worker droit ordre exist (cf. master_worker.h)
    //       . envoyer au worker droit élément à tester
    //       . note : c'est un des descendants qui enverra le résultat au master
    else{
        orderRet = MW_ORDER_EXIST;

        ret = write(data->fdToRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order exist to right son");

        ret = write(data->fdToRight, &elem, sizeof(float));
        myassert(ret == sizeof(float), "write elem exists to right son");
    }
    //END TODO
}


/************************************************************************
 * Somme
 ************************************************************************/
static void sumAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre sum\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, orderRet;
    float sum, tmp;

    sum = tmp = 0;
    // - traiter les cas où les fils n'existent pas
    // - pour chaque fils
    //       . envoyer ordre sum (cf. master_worker.h)
    //       . recevoir accusé de réception (cf. master_worker.h)
    //       . recevoir résultat (somme du fils) venant du fils
    if(data->pidLeft != -1){
        orderRet = MW_ORDER_SUM;

        ret = write(data->fdToLeft, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order sum to left son");

        ret = read(data->fdFromLeft , &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "read ret order sum from left son");
        myassert(orderRet == MW_ANSWER_SUM, "check ret order from left son is correct anwser");

        ret = read(data->fdFromLeft , &tmp, sizeof(float));
        myassert(ret == sizeof(float), "read ret sum value from left son");

        sum += tmp;
    }

    if(data->pidRight != -1){
        orderRet = MW_ORDER_SUM;

        ret = write(data->fdToRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order sum to right son");

        ret = read(data->fdFromRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "read ret order sum from right son");
        myassert(orderRet == MW_ANSWER_SUM, "check ret order from right son is correct anwser");

        ret = read(data->fdFromRight, &tmp, sizeof(float));
        myassert(ret == sizeof(float), "read ret sum value from right son");

        sum += tmp;
    }
    // - envoyer l'accusé de réception au père (cf. master_worker.h)
    // - envoyer le résultat (le cumul des deux quantités + la valeur locale) au père

    orderRet = MW_ANSWER_SUM;
    sum += data->elt * data->card;

    ret = write(data->fdOut, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write ret sum");
    ret = write(data->fdOut, &sum, sizeof(float));
    myassert(ret == sizeof(float), "write sum");
    //END TODO
}


/************************************************************************
 * Insertion d'un nouvel élément
 ************************************************************************/
static void insertAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre insert\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, orderRet;
    float elem;

    // - recevoir l'élément à insérer en provenance du père
    ret = read(data->fdIn, &elem, sizeof(float));
    myassert(ret == sizeof(float), "read elem insert");

    // - si élément courant == élément à tester
    //       . incrémenter la cardinalité courante
    //       . envoyer au master l'accusé de réception (cf. master_worker.h)
    if(elem == data->elt){
        data->card++;
        orderRet = MW_ANSWER_INSERT;

        ret = write(data->fdToMaster, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write ret insert");
    }
    // - sinon si (elt à tester < elt courant) et (pas de fils gauche)
    //       . créer un worker à gauche avec l'élément reçu du client
    //       . note : c'est ce worker qui enverra l'accusé de réception au master
    else if (elem < data->elt && data->pidLeft == -1){
        createLeftSon(data, elem);
    }
    // - sinon si (elt à tester > elt courant) et (pas de fils droit)
    //       . créer un worker à droite avec l'élément reçu du client
    //       . note : c'est ce worker qui enverra l'accusé de réception au master
    else if (elem > data->elt && data->pidRight == -1){
        createRightSon(data, elem);
    }
    // - sinon si (elt à insérer < elt courant)
    //       . envoyer au worker gauche ordre insert (cf. master_worker.h)
    //       . envoyer au worker gauche élément à insérer
    //       . note : c'est un des descendants qui enverra l'accusé de réception au master
    else if (elem < data->elt){
        orderRet = MW_ORDER_INSERT;

        ret = write(data->fdToLeft, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write insert order to left son");

        ret = write(data->fdToLeft, &elem, sizeof(float));
        myassert(ret == sizeof(float), "write insert elem to left son");
    }
    // - sinon (donc elt à insérer > elt courant)
    //       . envoyer au worker droit ordre insert (cf. master_worker.h)
    //       . envoyer au worker droit élément à insérer
    //       . note : c'est un des descendants qui enverra l'accusé de réception au master
    else if (elem > data->elt){
        orderRet = MW_ORDER_INSERT;

        ret = write(data->fdToRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write insert order to right son");

        ret = write(data->fdToRight, &elem, sizeof(float));
        myassert(ret == sizeof(float), "write insert elem to right son");
    }

    //END TODO
}


/************************************************************************
 * Affichage
 ************************************************************************/
static void printAction(Data *data)
{
    TRACE3("    [worker (%d, %d) {%g}] : ordre print\n", getpid(), getppid(), data->elt);
    myassert(data != NULL, "il faut l'environnement d'exécution");

    //TODO
    int ret, orderRet;
    // - si le fils gauche existe
    //       . envoyer ordre print (cf. master_worker.h)
    //       . recevoir accusé de réception (cf. master_worker.h)
    if(data->pidLeft != -1){
        orderRet = MW_ORDER_PRINT;
        ret = write(data->fdToLeft, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order print to left son");

        ret = read(data->fdFromLeft, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "read print anwser left son");
    }

    // - afficher l'élément courant avec sa cardinalité
    printf("Element : %g, occurences : %d \n", data->elt, data->card);

    // - si le fils droit existe
    //       . envoyer ordre print (cf. master_worker.h)
    //       . recevoir accusé de réception (cf. master_worker.h)
    if(data->pidRight != -1){
        orderRet = MW_ORDER_PRINT;
        ret = write(data->fdToRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write order print to right son");

        ret = read(data->fdFromRight, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "read print anwser right son");
    }
    // - envoyer l'accusé de réception au père (cf. master_worker.h)
    
    orderRet = MW_ANSWER_PRINT;

    ret = write(data->fdOut, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write ret print");

    //END TODO
}


/************************************************************************
 * Boucle principale de traitement
 ************************************************************************/
void loop(Data *data)
{
    bool end = false;

    while (! end)
    {
        int order;
        int ret = read(data->fdIn, &order, sizeof(int)); //read bloque tant que le père n'a rien envoyé
        myassert(ret == sizeof(int), "read ordre du père");

        switch(order)
        {
          case MW_ORDER_STOP:
            stopAction(data);
            end = true;
            break;
          case MW_ORDER_HOW_MANY:
            howManyAction(data);
            break;
          case MW_ORDER_MINIMUM:
            minimumAction(data);
            break;
          case MW_ORDER_MAXIMUM:
            maximumAction(data);
            break;
          case MW_ORDER_EXIST:
            existAction(data);
            break;
          case MW_ORDER_SUM:
            sumAction(data);
            break;
          case MW_ORDER_INSERT:
            insertAction(data);
            break;
          case MW_ORDER_PRINT:
            printAction(data);
            break;
          default:
            myassert(false, "ordre inconnu");
            exit(EXIT_FAILURE);
            break;
        }

        TRACE3("    [worker (%d, %d) {%g}] : fin ordre\n", getpid(), getppid(), data->elt);
    }
}


/************************************************************************
 * Programme principal
 ************************************************************************/

int main(int argc, char * argv[])
{
    Data data;
    parseArgs(argc, argv, &data);
    TRACE3("    [worker (%d, %d) {%g}] : début worker\n", getpid(), getppid(), data.elt);


    int answer = MW_ANSWER_INSERT;
    int ret = write(data.fdToMaster, &answer, sizeof(int));
    myassert(ret == sizeof(int), "write accusé création worker");

    loop(&data);

    ret = close(data.fdIn);
    myassert(ret != -1, "close fdIn");
    ret = close(data.fdOut);
    myassert(ret != -1, "close fdOut");
    ret = close(data.fdToMaster);
    myassert(ret != -1, "close fdToMaster");

    TRACE3("    [worker (%d, %d) {%g}] : fin worker\n", getpid(), getppid(), data.elt);
    return EXIT_SUCCESS;
}
